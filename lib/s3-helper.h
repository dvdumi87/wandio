/*
 * S3 backend helper for libwandio.
 *
 * Holds the per-process AWS C SDK plumbing (allocator, event loop group,
 * host resolver, client bootstrap, TLS context, credentials provider, S3
 * client) that the S3 reader and writer share.  All public entry points
 * are thread-safe; the underlying SDK objects are reference-counted and
 * are torn down when the last user releases the helper.
 */

#ifndef WANDIO_S3_HELPER_H
#define WANDIO_S3_HELPER_H 1

#include "config.h"

#ifdef HAVE_LIBAWS_S3

#    include <aws/auth/credentials.h>
#    include <aws/auth/signing_config.h>
#    include <aws/common/allocator.h>
#    include <aws/common/byte_buf.h>
#    include <aws/io/channel_bootstrap.h>
#    include <aws/io/event_loop.h>
#    include <aws/io/host_resolver.h>
#    include <aws/io/tls_channel_handler.h>
#    include <aws/s3/s3_client.h>
#    include <stdbool.h>
#    include <stdint.h>

/* Shared state used by both ior-s3 and iow-s3.  All fields are read-only
 * once aws_s3_helper_acquire() returns. */
struct aws_s3_helper {
        struct aws_allocator *allocator;
        struct aws_event_loop_group *el_group;
        struct aws_host_resolver *host_resolver;
        struct aws_client_bootstrap *bootstrap;
        struct aws_tls_ctx *tls_ctx;
        struct aws_tls_connection_options tls_conn_opts;
        struct aws_credentials_provider *creds;
        struct aws_signing_config_aws signing_cfg;
        struct aws_s3_client *s3_client;

        /* Owned strings backing the byte cursors above. */
        char *region;
};

/* Parsed view of an s3:// URI.  The strings are heap-allocated and must
 * be freed via aws_s3_uri_clean_up().  region may be NULL when the URI
 * does not pin the region; callers should fall back to the helper's
 * default region in that case. */
struct aws_s3_uri {
        char *region;
        char *bucket;
        char *key;        /* leading '/' included; never NULL */
        char *host;       /* "<bucket>.s3.<region>.amazonaws.com" */
};

/* Parse an "s3://[region@]bucket/key" URI.  Returns 0 on success, -1 on
 * malformed input.  *out is populated only on success. */
int aws_s3_parse_uri(const char *filename, struct aws_s3_uri *out,
                     const char *default_region);

/* Free strings owned by *uri (does not free uri itself). */
void aws_s3_uri_clean_up(struct aws_s3_uri *uri);

/* Acquire a reference to the shared helper.  The first call performs SDK
 * initialisation; subsequent calls just bump the refcount.  Returns NULL
 * on failure with errno set. */
struct aws_s3_helper *aws_s3_helper_acquire(void);

/* Release a previously acquired reference.  When the last reference is
 * dropped, the helper and its SDK objects are torn down. */
void aws_s3_helper_release(struct aws_s3_helper *helper);

#endif /* HAVE_LIBAWS_S3 */

#endif /* WANDIO_S3_HELPER_H */
