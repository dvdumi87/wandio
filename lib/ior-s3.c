/*
 * libwandio IO module implementing an AWS S3 reader using the AWS C SDK.
 *
 * The S3 client is asynchronous, but wandio's reader interface is
 * synchronous and serial.  We bridge the two by issuing one ranged
 * GetObject meta-request at a time and waiting on a per-io
 * mutex/condition variable until the SDK's body and finish callbacks
 * have populated our buffer.
 */

#define _GNU_SOURCE 1
#include "config.h"

#ifdef HAVE_LIBAWS_S3

#    include <assert.h>
#    include <errno.h>
#    include <inttypes.h>
#    include <pthread.h>
#    include <stdio.h>
#    include <stdlib.h>
#    include <string.h>

#    include <aws/common/byte_buf.h>
#    include <aws/common/error.h>
#    include <aws/common/string.h>
#    include <aws/http/request_response.h>
#    include <aws/s3/s3_client.h>

#    include "s3-helper.h"
#    include "wandio.h"
#    include "wandio_internal.h"

/* 1 MiB ranged GETs.  Large enough to amortise per-request overhead but
 * small enough that a wandio_seek that invalidates the buffer doesn't
 * waste much. */
#    define S3_READ_CHUNK (1024 * 1024)

struct s3_t {
        struct aws_s3_helper *helper;
        struct aws_s3_uri uri;

        int64_t total_length; /* size of the object in bytes */
        int64_t offset;       /* next byte the caller will read */

        /* Buffered chunk: bytes [buf_start, buf_start + buf_len) of the
         * object live in buf, and the next byte to deliver is at buf_pos. */
        uint8_t *buf;
        int64_t buf_start;
        size_t buf_len;
        size_t buf_pos;

        /* Synchronisation for an in-flight meta-request.  request_done is
         * set under mtx by the finish callback once the SDK is done with
         * the request. */
        pthread_mutex_t mtx;
        pthread_cond_t cv;
        bool request_done;
        int request_error;
        size_t bytes_received;
};

extern io_source_t s3_source;

#    define DATA(io) ((struct s3_t *)((io)->data))

io_t *s3_open(const char *filename);
static int64_t s3_read(io_t *io, void *buffer, int64_t len);
static int64_t s3_tell(io_t *io);
static int64_t s3_seek(io_t *io, int64_t offset, int whence);
static void s3_close(io_t *io);

/* ------------------------------------------------------------------ */

static int head_headers_cb(struct aws_s3_meta_request *mr,
                           const struct aws_http_headers *headers,
                           int response_status, void *user_data) {
        (void)mr;
        struct s3_t *s = user_data;
        if (response_status / 100 != 2)
                return AWS_OP_SUCCESS;

        struct aws_byte_cursor val;
        if (aws_http_headers_get(headers,
                                 aws_byte_cursor_from_c_str("Content-Length"),
                                 &val) == AWS_OP_SUCCESS) {
                /* val isn't NUL-terminated; copy into a small stack buffer. */
                char tmp[32];
                size_t n = val.len < sizeof(tmp) - 1 ? val.len : sizeof(tmp) - 1;
                memcpy(tmp, val.ptr, n);
                tmp[n] = '\0';
                s->total_length = strtoll(tmp, NULL, 10);
        }
        return AWS_OP_SUCCESS;
}

static int range_body_cb(struct aws_s3_meta_request *mr,
                         const struct aws_byte_cursor *body,
                         uint64_t range_start, void *user_data) {
        (void)mr;
        (void)range_start;
        struct s3_t *s = user_data;
        /* The SDK guarantees range_start matches the requested range and
         * delivers chunks in order for a non-split GET, but be defensive:
         * we cap the copy to the buffer we allocated. */
        size_t room = (size_t)S3_READ_CHUNK - s->bytes_received;
        size_t to_copy = body->len < room ? body->len : room;
        memcpy(s->buf + s->bytes_received, body->ptr, to_copy);
        s->bytes_received += to_copy;
        return AWS_OP_SUCCESS;
}

static void request_finish_cb(struct aws_s3_meta_request *mr,
                              const struct aws_s3_meta_request_result *result,
                              void *user_data) {
        (void)mr;
        struct s3_t *s = user_data;
        pthread_mutex_lock(&s->mtx);
        s->request_done = true;
        s->request_error = result->error_code;
        pthread_cond_signal(&s->cv);
        pthread_mutex_unlock(&s->mtx);
}

static void wait_for_request(struct s3_t *s) {
        pthread_mutex_lock(&s->mtx);
        while (!s->request_done)
                pthread_cond_wait(&s->cv, &s->mtx);
        pthread_mutex_unlock(&s->mtx);
}

/* Build an aws_http_message describing a single S3 request: GET / HEAD on
 * the given path with the standard Host header (and an optional Range).
 * Returns NULL on failure. */
static struct aws_http_message *
build_message(struct aws_s3_helper *h, const char *method, const char *host,
              const char *path, const char *range) {
        struct aws_http_message *msg = aws_http_message_new_request(h->allocator);
        if (!msg)
                return NULL;
        if (aws_http_message_set_request_method(
                msg, aws_byte_cursor_from_c_str(method)) ||
            aws_http_message_set_request_path(
                msg, aws_byte_cursor_from_c_str(path)))
                goto fail;

        struct aws_http_header host_h = {
            .name = aws_byte_cursor_from_c_str("Host"),
            .value = aws_byte_cursor_from_c_str(host),
        };
        if (aws_http_message_add_header(msg, host_h))
                goto fail;

        struct aws_http_header len_h = {
            .name = aws_byte_cursor_from_c_str("Content-Length"),
            .value = aws_byte_cursor_from_c_str("0"),
        };
        if (aws_http_message_add_header(msg, len_h))
                goto fail;

        if (range) {
                struct aws_http_header range_h = {
                    .name = aws_byte_cursor_from_c_str("Range"),
                    .value = aws_byte_cursor_from_c_str(range),
                };
                if (aws_http_message_add_header(msg, range_h))
                        goto fail;
        }
        return msg;

fail:
        aws_http_message_release(msg);
        return NULL;
}

/* Issue a HEAD request and block until it completes; populates
 * s->total_length on success. */
static int do_head(struct s3_t *s) {
        struct aws_http_message *msg = build_message(
            s->helper, "HEAD", s->uri.host, s->uri.key, NULL);
        if (!msg)
                return -1;

        s->request_done = false;
        s->request_error = 0;

        struct aws_s3_meta_request_options opts;
        memset(&opts, 0, sizeof(opts));
        opts.type = AWS_S3_META_REQUEST_TYPE_DEFAULT;
        opts.operation_name = aws_byte_cursor_from_c_str("HeadObject");
        opts.message = msg;
        opts.user_data = s;
        opts.headers_callback = head_headers_cb;
        opts.finish_callback = request_finish_cb;

        struct aws_s3_meta_request *mr =
            aws_s3_client_make_meta_request(s->helper->s3_client, &opts);
        aws_http_message_release(msg);
        if (!mr)
                return -1;

        wait_for_request(s);
        aws_s3_meta_request_release(mr);
        return s->request_error == AWS_OP_SUCCESS ? 0 : -1;
}

/* Fetch one chunk starting at s->offset into s->buf.  Returns bytes read
 * (0 at EOF, -1 on error). */
static int64_t fill_buffer(struct s3_t *s) {
        if (s->total_length >= 0 && s->offset >= s->total_length) {
                s->buf_start = s->offset;
                s->buf_len = 0;
                s->buf_pos = 0;
                return 0;
        }

        int64_t end = s->offset + S3_READ_CHUNK - 1;
        if (s->total_length >= 0 && end >= s->total_length)
                end = s->total_length - 1;

        char range[64];
        snprintf(range, sizeof(range), "bytes=%" PRId64 "-%" PRId64, s->offset,
                 end);

        struct aws_http_message *msg = build_message(
            s->helper, "GET", s->uri.host, s->uri.key, range);
        if (!msg)
                return -1;

        s->request_done = false;
        s->request_error = 0;
        s->bytes_received = 0;

        struct aws_s3_meta_request_options opts;
        memset(&opts, 0, sizeof(opts));
        opts.type = AWS_S3_META_REQUEST_TYPE_DEFAULT;
        opts.operation_name = aws_byte_cursor_from_c_str("GetObject");
        opts.message = msg;
        opts.user_data = s;
        opts.body_callback = range_body_cb;
        opts.finish_callback = request_finish_cb;

        struct aws_s3_meta_request *mr =
            aws_s3_client_make_meta_request(s->helper->s3_client, &opts);
        aws_http_message_release(msg);
        if (!mr)
                return -1;

        wait_for_request(s);
        aws_s3_meta_request_release(mr);

        if (s->request_error != AWS_OP_SUCCESS) {
                s->buf_len = 0;
                s->buf_pos = 0;
                return -1;
        }

        s->buf_start = s->offset;
        s->buf_len = s->bytes_received;
        s->buf_pos = 0;
        return (int64_t)s->bytes_received;
}

/* ------------------------------------------------------------------ */

DLLEXPORT io_t *s3_open(const char *filename) {
        io_t *io = calloc(1, sizeof(io_t));
        if (!io)
                return NULL;
        struct s3_t *s = calloc(1, sizeof(*s));
        if (!s) {
                free(io);
                return NULL;
        }
        io->data = s;
        io->source = &s3_source;

        s->helper = aws_s3_helper_acquire();
        if (!s->helper)
                goto fail;
        if (aws_s3_parse_uri(filename, &s->uri, s->helper->region) < 0) {
                fprintf(stderr, "wandio: malformed S3 URI: %s\n", filename);
                goto fail;
        }
        s->buf = malloc(S3_READ_CHUNK);
        if (!s->buf)
                goto fail;
        if (pthread_mutex_init(&s->mtx, NULL) != 0)
                goto fail;
        if (pthread_cond_init(&s->cv, NULL) != 0) {
                pthread_mutex_destroy(&s->mtx);
                goto fail;
        }

        s->total_length = -1;
        s->offset = 0;
        s->buf_start = 0;
        s->buf_len = 0;
        s->buf_pos = 0;

        if (do_head(s) < 0) {
                fprintf(stderr,
                        "wandio: S3 HEAD failed for %s\n", filename);
                pthread_cond_destroy(&s->cv);
                pthread_mutex_destroy(&s->mtx);
                goto fail;
        }
        return io;

fail:
        free(s->buf);
        aws_s3_uri_clean_up(&s->uri);
        if (s->helper)
                aws_s3_helper_release(s->helper);
        free(s);
        free(io);
        return NULL;
}

static int64_t s3_read(io_t *io, void *buffer, int64_t len) {
        struct s3_t *s = DATA(io);
        if (len <= 0)
                return 0;

        int64_t produced = 0;
        while (produced < len) {
                /* Refill if buffer doesn't cover s->offset, or is exhausted. */
                if (s->buf_len == 0 || s->buf_pos >= s->buf_len ||
                    s->offset < s->buf_start ||
                    s->offset >= s->buf_start + (int64_t)s->buf_len) {
                        int64_t got = fill_buffer(s);
                        if (got < 0)
                                return produced > 0 ? produced : -1;
                        if (got == 0)
                                break; /* EOF */
                }
                /* Position within the current buffer. */
                size_t pos = (size_t)(s->offset - s->buf_start);
                size_t avail = s->buf_len - pos;
                size_t want = (size_t)(len - produced);
                size_t take = avail < want ? avail : want;
                if (buffer)
                        memcpy((uint8_t *)buffer + produced, s->buf + pos, take);
                produced += take;
                s->offset += take;
                s->buf_pos = pos + take;
        }
        return produced;
}

static int64_t s3_tell(io_t *io) { return DATA(io)->offset; }

static int64_t s3_seek(io_t *io, int64_t offset, int whence) {
        struct s3_t *s = DATA(io);
        int64_t target;
        switch (whence) {
        case SEEK_SET:
                target = offset;
                break;
        case SEEK_CUR:
                target = s->offset + offset;
                break;
        case SEEK_END:
                if (s->total_length < 0)
                        return -1;
                target = s->total_length + offset;
                break;
        default:
                return -1;
        }
        if (target < 0)
                return -1;
        s->offset = target;
        /* Drop any cached chunk that no longer covers the new offset. */
        if (target < s->buf_start ||
            target >= s->buf_start + (int64_t)s->buf_len) {
                s->buf_len = 0;
                s->buf_pos = 0;
        } else {
                s->buf_pos = (size_t)(target - s->buf_start);
        }
        return target;
}

static void s3_close(io_t *io) {
        struct s3_t *s = DATA(io);
        free(s->buf);
        pthread_cond_destroy(&s->cv);
        pthread_mutex_destroy(&s->mtx);
        aws_s3_uri_clean_up(&s->uri);
        aws_s3_helper_release(s->helper);
        free(s);
        free(io);
}

io_source_t s3_source = {"s3",     s3_read, NULL,
                         s3_tell, s3_seek, s3_close};

#endif /* HAVE_LIBAWS_S3 */
