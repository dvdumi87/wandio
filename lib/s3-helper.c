/*
 * S3 backend helper for libwandio (see s3-helper.h).
 */

#define _GNU_SOURCE
#include "config.h"

#ifdef HAVE_LIBAWS_S3

#    include "s3-helper.h"

#    include <aws/auth/auth.h>
#    include <aws/common/error.h>
#    include <aws/common/string.h>
#    include <aws/http/http.h>
#    include <aws/io/io.h>
#    include <aws/s3/s3.h>
#    include <ctype.h>
#    include <errno.h>
#    include <pthread.h>
#    include <stdlib.h>
#    include <string.h>

/* The AWS SDK requires per-process initialisation exactly once; we use a
 * pthread_once for this and never tear it down.  The helper itself is
 * reference-counted under a mutex so it can be created lazily by the
 * first caller and destroyed when the last caller releases it. */

static pthread_once_t s3_lib_once = PTHREAD_ONCE_INIT;

static void s3_lib_init(void) {
        struct aws_allocator *alloc = aws_default_allocator();
        aws_io_library_init(alloc);
        aws_http_library_init(alloc);
        aws_auth_library_init(alloc);
        aws_s3_library_init(alloc);
}

static pthread_mutex_t helper_mtx = PTHREAD_MUTEX_INITIALIZER;
static struct aws_s3_helper *helper_instance = NULL;
static unsigned int helper_refcount = 0;

static const char *default_region(void) {
        const char *r = getenv("AWS_REGION");
        if (r && *r)
                return r;
        r = getenv("AWS_DEFAULT_REGION");
        if (r && *r)
                return r;
        return "us-east-1";
}

static void helper_destroy(struct aws_s3_helper *h) {
        if (!h)
                return;
        if (h->s3_client)
                aws_s3_client_release(h->s3_client);
        if (h->creds)
                aws_credentials_provider_release(h->creds);
        aws_tls_connection_options_clean_up(&h->tls_conn_opts);
        if (h->tls_ctx)
                aws_tls_ctx_release(h->tls_ctx);
        if (h->bootstrap)
                aws_client_bootstrap_release(h->bootstrap);
        if (h->host_resolver)
                aws_host_resolver_release(h->host_resolver);
        if (h->el_group)
                aws_event_loop_group_release(h->el_group);
        free(h->region);
        free(h);
}

static struct aws_s3_helper *helper_create(void) {
        struct aws_s3_helper *h = calloc(1, sizeof(*h));
        if (!h)
                return NULL;

        h->allocator = aws_default_allocator();
        h->region = strdup(default_region());
        if (!h->region)
                goto fail;

        h->el_group =
            aws_event_loop_group_new_default(h->allocator, 0, NULL);
        if (!h->el_group)
                goto fail;

        struct aws_host_resolver_default_options hr_opts = {
            .max_entries = 16,
            .el_group = h->el_group,
        };
        h->host_resolver =
            aws_host_resolver_new_default(h->allocator, &hr_opts);
        if (!h->host_resolver)
                goto fail;

        struct aws_client_bootstrap_options bs_opts = {
            .event_loop_group = h->el_group,
            .host_resolver = h->host_resolver,
        };
        h->bootstrap = aws_client_bootstrap_new(h->allocator, &bs_opts);
        if (!h->bootstrap)
                goto fail;

        struct aws_tls_ctx_options tls_opts;
        aws_tls_ctx_options_init_default_client(&tls_opts, h->allocator);
        h->tls_ctx = aws_tls_client_ctx_new(h->allocator, &tls_opts);
        aws_tls_ctx_options_clean_up(&tls_opts);
        if (!h->tls_ctx)
                goto fail;
        aws_tls_connection_options_init_from_ctx(&h->tls_conn_opts, h->tls_ctx);

        struct aws_credentials_provider_chain_default_options cred_opts = {
            .bootstrap = h->bootstrap,
            .tls_ctx = h->tls_ctx,
        };
        h->creds = aws_credentials_provider_new_chain_default(h->allocator,
                                                              &cred_opts);
        if (!h->creds)
                goto fail;

        memset(&h->signing_cfg, 0, sizeof(h->signing_cfg));
        h->signing_cfg.config_type = AWS_SIGNING_CONFIG_AWS;
        h->signing_cfg.algorithm = AWS_SIGNING_ALGORITHM_V4;
        h->signing_cfg.signature_type = AWS_ST_HTTP_REQUEST_HEADERS;
        h->signing_cfg.region = aws_byte_cursor_from_c_str(h->region);
        h->signing_cfg.service = aws_byte_cursor_from_c_str("s3");
        h->signing_cfg.signed_body_header = AWS_SBHT_X_AMZ_CONTENT_SHA256;
        h->signing_cfg.flags.use_double_uri_encode = false;
        h->signing_cfg.flags.should_normalize_uri_path = true;
        h->signing_cfg.credentials_provider = h->creds;

        struct aws_s3_client_config s3_cfg;
        memset(&s3_cfg, 0, sizeof(s3_cfg));
        s3_cfg.client_bootstrap = h->bootstrap;
        s3_cfg.region = h->signing_cfg.region;
        s3_cfg.signing_config = &h->signing_cfg;
        s3_cfg.tls_mode = AWS_MR_TLS_ENABLED;
        s3_cfg.tls_connection_options = &h->tls_conn_opts;
        h->s3_client = aws_s3_client_new(h->allocator, &s3_cfg);
        if (!h->s3_client)
                goto fail;

        return h;

fail:
        helper_destroy(h);
        return NULL;
}

struct aws_s3_helper *aws_s3_helper_acquire(void) {
        pthread_once(&s3_lib_once, s3_lib_init);

        pthread_mutex_lock(&helper_mtx);
        if (helper_instance == NULL) {
                helper_instance = helper_create();
                if (helper_instance == NULL) {
                        pthread_mutex_unlock(&helper_mtx);
                        errno = EIO;
                        return NULL;
                }
        }
        helper_refcount++;
        pthread_mutex_unlock(&helper_mtx);
        return helper_instance;
}

void aws_s3_helper_release(struct aws_s3_helper *helper) {
        if (!helper)
                return;
        pthread_mutex_lock(&helper_mtx);
        if (helper_refcount == 0 || helper != helper_instance) {
                pthread_mutex_unlock(&helper_mtx);
                return;
        }
        if (--helper_refcount == 0) {
                struct aws_s3_helper *to_destroy = helper_instance;
                helper_instance = NULL;
                pthread_mutex_unlock(&helper_mtx);
                helper_destroy(to_destroy);
                return;
        }
        pthread_mutex_unlock(&helper_mtx);
}

int aws_s3_parse_uri(const char *filename, struct aws_s3_uri *out,
                     const char *default_reg) {
        if (!filename || !out)
                return -1;

        const char *p = filename;
        if (strncmp(p, "s3://", 5) != 0)
                return -1;
        p += 5;

        memset(out, 0, sizeof(*out));

        /* Optional "region@" prefix before the bucket name.  We require it
         * to match a /^[A-Za-z0-9-]+@/ pattern so that buckets with '@' in
         * any future S3 key escape do not get misparsed. */
        const char *at = strchr(p, '@');
        const char *slash = strchr(p, '/');
        if (at && (!slash || at < slash)) {
                int valid = at != p;
                for (const char *q = p; q < at && valid; q++)
                        if (!isalnum((unsigned char)*q) && *q != '-')
                                valid = 0;
                if (valid) {
                        size_t rl = at - p;
                        out->region = malloc(rl + 1);
                        if (!out->region)
                                goto oom;
                        memcpy(out->region, p, rl);
                        out->region[rl] = '\0';
                        p = at + 1;
                        slash = strchr(p, '/');
                }
        }

        if (!slash || slash == p)
                goto bad;

        size_t bl = slash - p;
        out->bucket = malloc(bl + 1);
        if (!out->bucket)
                goto oom;
        memcpy(out->bucket, p, bl);
        out->bucket[bl] = '\0';

        /* Key includes the leading '/' so it is a valid HTTP path. */
        size_t kl = strlen(slash);
        if (kl < 2)
                goto bad;
        out->key = strdup(slash);
        if (!out->key)
                goto oom;

        const char *region = out->region ? out->region : default_reg;
        if (!region || !*region)
                region = "us-east-1";

        size_t hl = bl + strlen(region) + sizeof(".s3..amazonaws.com");
        out->host = malloc(hl);
        if (!out->host)
                goto oom;
        snprintf(out->host, hl, "%s.s3.%s.amazonaws.com", out->bucket, region);

        return 0;

oom:
        errno = ENOMEM;
bad:
        aws_s3_uri_clean_up(out);
        return -1;
}

void aws_s3_uri_clean_up(struct aws_s3_uri *uri) {
        if (!uri)
                return;
        free(uri->region);
        free(uri->bucket);
        free(uri->key);
        free(uri->host);
        memset(uri, 0, sizeof(*uri));
}

#endif /* HAVE_LIBAWS_S3 */
