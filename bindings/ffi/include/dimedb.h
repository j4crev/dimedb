#ifndef DIMEDB_H
#define DIMEDB_H

#include <stddef.h>
#include <stdint.h>

#ifdef __cplusplus
extern "C" {
#endif

/* Opaque handle to an open dimeDB DynamicEngine instance. */
typedef struct DimeDbHandle DimeDbHandle;

/*
 * Return codes:
 *   0  -> success (output buffer, if any, contains JSON result)
 *   1  -> poll_completions returned >= 1 completion(s) (binary frame in out_ptr)
 *   0  -> poll_completions timed out with no completions ready
 *  -1  -> error (out_ptr/out_len contains UTF-8 error message) or channel closed
 *  -2  -> invalid arguments (e.g. NULL handle)
 *
 * Every non-NULL buffer written to *out_ptr MUST be freed with dimedb_free_buf(*out_ptr, *out_len).
 */

DimeDbHandle *dimedb_open(
    const uint8_t *config_json_ptr,
    size_t config_json_len,
    const uint8_t *wasm_ptr,
    size_t wasm_len,
    uint8_t **err_ptr,
    size_t *err_len
);

/*
 * Signals any background dimedb_poll_completions waiter to wake immediately and
 * return -1, without freeing the handle. Call this and join your poller thread
 * before calling dimedb_close.
 */
void dimedb_begin_close(DimeDbHandle *handle);

int32_t dimedb_close(
    DimeDbHandle *handle,
    uint8_t **err_ptr,
    size_t *err_len
);

int32_t dimedb_call_sync(
    DimeDbHandle *handle,
    const uint8_t *cmd_ptr,
    size_t cmd_len,
    const uint8_t *req_id_ptr,
    size_t req_id_len,
    const uint8_t *args_json_ptr,
    size_t args_json_len,
    uint8_t **out_ptr,
    size_t *out_len
);

int32_t dimedb_submit(
    DimeDbHandle *handle,
    const uint8_t *cmd_ptr,
    size_t cmd_len,
    const uint8_t *req_id_ptr,
    size_t req_id_len,
    const uint8_t *args_json_ptr,
    size_t args_json_len,
    uint64_t tag,
    uint8_t **err_ptr,
    size_t *err_len
);

/*
 * Blocks up to timeout_ms waiting for >= 1 completion from dimedb_submit, then
 * drains all immediately ready completions into a single binary buffer:
 *   [count: u32 LE]
 *   repeat count times:
 *     [tag: u64 LE][json_len: u32 LE][outcome_json_bytes...]
 *
 * Returns:
 *   1  -> completions written to *out_ptr / *out_len
 *   0  -> timeout (no completions ready)
 *  -1  -> engine closed (poller should exit)
 *  -2  -> invalid handle
 */
int32_t dimedb_poll_completions(
    DimeDbHandle *handle,
    uint32_t timeout_ms,
    uint8_t **out_ptr,
    size_t *out_len
);

int32_t dimedb_lookup(
    DimeDbHandle *handle,
    const uint8_t *req_id_ptr,
    size_t req_id_len,
    uint8_t **out_ptr,
    size_t *out_len
);

int32_t dimedb_get(
    DimeDbHandle *handle,
    const uint8_t *table_ptr,
    size_t table_len,
    const uint8_t *key_json_ptr,
    size_t key_json_len,
    uint8_t **out_ptr,
    size_t *out_len
);

int32_t dimedb_list(
    DimeDbHandle *handle,
    const uint8_t *table_ptr,
    size_t table_len,
    const uint8_t *after_json_ptr,
    size_t after_json_len,
    uint32_t limit,
    uint8_t **out_ptr,
    size_t *out_len
);

int32_t dimedb_find(
    DimeDbHandle *handle,
    const uint8_t *table_ptr,
    size_t table_len,
    const uint8_t *field_ptr,
    size_t field_len,
    const uint8_t *value_json_ptr,
    size_t value_json_len,
    uint32_t limit,
    uint8_t **out_ptr,
    size_t *out_len
);

int32_t dimedb_hot_swap(
    DimeDbHandle *handle,
    const uint8_t *wasm_ptr,
    size_t wasm_len,
    uint8_t **out_ptr,
    size_t *out_len
);

int32_t dimedb_backup(
    DimeDbHandle *handle,
    const uint8_t *target_dir_ptr,
    size_t target_dir_len,
    uint8_t **out_ptr,
    size_t *out_len
);

uint64_t dimedb_published_seq(DimeDbHandle *handle);

int32_t dimedb_stats(
    DimeDbHandle *handle,
    uint8_t **out_ptr,
    size_t *out_len
);

int32_t dimedb_is_stopped(DimeDbHandle *handle);

void dimedb_free_buf(uint8_t *ptr, size_t len);

#ifdef __cplusplus
}
#endif

#endif /* DIMEDB_H */
