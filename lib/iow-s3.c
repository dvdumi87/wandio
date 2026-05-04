/*
 * libwandio IO module implementing an AWS S3 writer using the AWS C SDK.
 *
 * The writer drives a single AWS_S3_META_REQUEST_TYPE_PUT_OBJECT
 * meta-request configured with `send_using_async_writes`, fed via
 * aws_s3_meta_request_write().  Each call into the wandio write hook is
 * forwarded synchronously: we wait on the future returned by the SDK
 * before returning, so the caller is free to release/reuse its buffer.
 * The upload is finalised in s3_wclose() by sending an EOF write and
 * waiting for the meta-request finish callback.
 */

#define _GNU_SOURCE 1
#include "config.h"

#ifdef HAVE_LIBAWS_S3

#    include <assert.h>
#    include <errno.h>
#    include <pthread.h>
#    include <stdint.h>
#    include <stdio.h>
#    include <stdlib.h>
#    include <string.h>

#    include <aws/common/byte_buf.h>
#    include <aws/common/error.h>
#    include <aws/http/request_response.h>
#    include <aws/io/future.h>
#    include <aws/s3/s3_client.h>

#    include "s3-helper.h"
#    include "wandio.h"
#    include "wandio_internal.h"

struct s3_w_t {
        struct aws_s3_helper *helper;
        struct aws_s3_uri uri;
        struct aws_s3_meta_request *mr;

        /* Tracks completion of the entire upload (set from the SDK's
         * finish callback). */
        pthread_mutex_t mtx;
        pthread_cond_t cv;
        bool finished;
        int finish_error;
};

extern iow_source_t s3_wsource;

#    define DATA(iow) ((struct s3_w_t *)((iow)->data))

iow_t *s3_wopen(const char *filename);
static int64_t s3_wwrite(iow_t *iow, const char *buffer, int64_t len);
static int s3_wflush(iow_t *iow);
static void s3_wclose(iow_t *iow);

/* ------------------------------------------------------------------ */

static void put_finish_cb(struct aws_s3_meta_request *mr,
                          const struct aws_s3_meta_request_result *result,
                          void *user_data) {
        (void)mr;
        struct s3_w_t *s = user_data;
        pthread_mutex_lock(&s->mtx);
        s->finished = true;
        s->finish_error = result->error_code;
        pthread_cond_signal(&s->cv);
        pthread_mutex_unlock(&s->mtx);
}

/* Push one chunk to the SDK and block until the future signals that the
 * SDK has copied/consumed it.  Returns 0 on success, -1 on failure. */
static int write_chunk(struct s3_w_t *s, const uint8_t *buf, size_t len,
                       bool eof) {
        if (!s->mr)
                return -1;
        struct aws_byte_cursor cur = {.ptr = (uint8_t *)buf, .len = len};
        struct aws_future_void *fut =
            aws_s3_meta_request_write(s->mr, cur, eof);
        if (!fut)
                return -1;
        /* timeout_ns == 0 means wait forever.  The SDK guarantees the
         * future is eventually completed, either by a successful copy or
         * by the meta-request failing. */
        aws_future_void_wait(fut, UINT64_MAX);
        int err = aws_future_void_get_error(fut);
        aws_future_void_release(fut);
        return err == AWS_OP_SUCCESS ? 0 : -1;
}

/* ------------------------------------------------------------------ */

DLLEXPORT iow_t *s3_wopen(const char *filename) {
        iow_t *iow = calloc(1, sizeof(iow_t));
        if (!iow)
                return NULL;
        struct s3_w_t *s = calloc(1, sizeof(*s));
        if (!s) {
                free(iow);
                return NULL;
        }
        iow->data = s;
        iow->source = &s3_wsource;

        s->helper = aws_s3_helper_acquire();
        if (!s->helper)
                goto fail;
        if (aws_s3_parse_uri(filename, &s->uri, s->helper->region) < 0) {
                fprintf(stderr, "wandio: malformed S3 URI: %s\n", filename);
                goto fail;
        }
        if (pthread_mutex_init(&s->mtx, NULL) != 0)
                goto fail;
        if (pthread_cond_init(&s->cv, NULL) != 0) {
                pthread_mutex_destroy(&s->mtx);
                goto fail;
        }

        struct aws_http_message *msg =
            aws_http_message_new_request(s->helper->allocator);
        if (!msg)
                goto fail_sync;

        if (aws_http_message_set_request_method(
                msg, aws_byte_cursor_from_c_str("PUT")) ||
            aws_http_message_set_request_path(
                msg, aws_byte_cursor_from_c_str(s->uri.key))) {
                aws_http_message_release(msg);
                goto fail_sync;
        }

        struct aws_http_header host_h = {
            .name = aws_byte_cursor_from_c_str("Host"),
            .value = aws_byte_cursor_from_c_str(s->uri.host),
        };
        struct aws_http_header type_h = {
            .name = aws_byte_cursor_from_c_str("Content-Type"),
            .value = aws_byte_cursor_from_c_str("application/octet-stream"),
        };
        if (aws_http_message_add_header(msg, host_h) ||
            aws_http_message_add_header(msg, type_h)) {
                aws_http_message_release(msg);
                goto fail_sync;
        }

        struct aws_s3_meta_request_options opts;
        memset(&opts, 0, sizeof(opts));
        opts.type = AWS_S3_META_REQUEST_TYPE_PUT_OBJECT;
        opts.message = msg;
        opts.send_using_async_writes = true;
        opts.user_data = s;
        opts.finish_callback = put_finish_cb;

        s->mr = aws_s3_client_make_meta_request(s->helper->s3_client, &opts);
        aws_http_message_release(msg);
        if (!s->mr)
                goto fail_sync;

        return iow;

fail_sync:
        pthread_cond_destroy(&s->cv);
        pthread_mutex_destroy(&s->mtx);
fail:
        aws_s3_uri_clean_up(&s->uri);
        if (s->helper)
                aws_s3_helper_release(s->helper);
        free(s);
        free(iow);
        return NULL;
}

static int64_t s3_wwrite(iow_t *iow, const char *buffer, int64_t len) {
        struct s3_w_t *s = DATA(iow);
        if (len <= 0)
                return 0;
        if (write_chunk(s, (const uint8_t *)buffer, (size_t)len, false) < 0)
                return -1;
        return len;
}

static int s3_wflush(iow_t *iow) {
        /* The SDK manages its own staging buffers and uploads parts as
         * soon as a part-sized boundary is reached.  We have no
         * application-side buffer to flush, so this is a no-op. */
        (void)iow;
        return 0;
}

static void s3_wclose(iow_t *iow) {
        struct s3_w_t *s = DATA(iow);
        if (s->mr) {
                /* Signal EOF so the SDK completes the multipart upload. */
                (void)write_chunk(s, NULL, 0, true);

                /* Wait for the upload to finish before we free anything
                 * the SDK callbacks might still touch. */
                pthread_mutex_lock(&s->mtx);
                while (!s->finished)
                        pthread_cond_wait(&s->cv, &s->mtx);
                pthread_mutex_unlock(&s->mtx);

                if (s->finish_error != AWS_OP_SUCCESS) {
                        fprintf(stderr,
                                "wandio: S3 upload of s3://%s%s failed: %s\n",
                                s->uri.bucket, s->uri.key,
                                aws_error_str(s->finish_error));
                }

                aws_s3_meta_request_release(s->mr);
                s->mr = NULL;
        }

        pthread_cond_destroy(&s->cv);
        pthread_mutex_destroy(&s->mtx);
        aws_s3_uri_clean_up(&s->uri);
        aws_s3_helper_release(s->helper);
        free(s);
        free(iow);
}

iow_source_t s3_wsource = {"s3w", s3_wwrite, s3_wflush, s3_wclose};

#endif /* HAVE_LIBAWS_S3 */
