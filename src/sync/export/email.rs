/*
 * SPDX-FileCopyrightText: 2020 Stalwart Labs LLC <hello@stalw.art>
 *
 * SPDX-License-Identifier: Apache-2.0 OR MIT
 */

use std::collections::{HashMap, HashSet};

use serde_json::{Map, Value, json};

use super::common::{jid, target_query_get};
use super::{Maps, Net, Plan, Uploader};
use crate::error::Error;
use crate::jmap::error::JmapError;
use crate::jmap::request::{Request, check_method_error, get_objects};
use crate::jmap::wire::JmapId;
use crate::logging::{LEVEL_PROGRESS, Logger};
use crate::sync::import_jmap::mapping::{EMAIL_SELECT, EmailRow, TargetResolver, row_to_email};
use crate::sync::keys::{EmailIndex, EmailKey, email_index, email_keys, index_from_json};
use crate::sync::{Context, TypeCounts};
use crate::types::ObjectType;

fn server_index(v: &Value) -> EmailIndex {
    let arr = |k: &str| {
        v.get(k)
            .and_then(Value::as_array)
            .map(|a| {
                a.iter()
                    .filter_map(|x| x.get("email").and_then(Value::as_str).map(str::to_owned))
                    .collect::<Vec<_>>()
            })
            .unwrap_or_default()
    };
    let mids: Vec<String> = v
        .get("messageId")
        .and_then(Value::as_array)
        .map(|a| {
            a.iter()
                .filter_map(|x| x.as_str().map(str::to_owned))
                .collect()
        })
        .unwrap_or_default();
    email_index(
        &mids,
        &arr("from"),
        v.get("subject").and_then(Value::as_str).unwrap_or(""),
        v.get("sentAt").and_then(Value::as_str).unwrap_or(""),
        &arr("to"),
    )
}

pub fn reconcile(
    ctx: &Context,
    net: &Net,
    maps: &mut Maps,
    counts: &mut TypeCounts,
    logger: &Logger,
    email_batch_size: usize,
    initial_email_state: Option<&str>,
) -> Result<Plan, Error> {
    if email_batch_size > 1 {
        let state = initial_email_state.ok_or_else(|| {
            Error::Partial("batched Email/import did not receive an initial Email state".to_owned())
        })?;
        return reconcile_batched(ctx, net, maps, counts, logger, email_batch_size, state);
    }
    let ty = ObjectType::Email;

    let target_min = target_query_get(net, ty, Some(&["messageId"])).map_err(Error::from)?;
    let mut indices: Vec<EmailIndex> = target_min.iter().map(server_index).collect();

    let fallback_ids: Vec<JmapId> = target_min
        .iter()
        .zip(indices.iter())
        .filter(|(_, i)| i.mids.is_empty())
        .filter_map(|(v, _)| jid(v).map(JmapId))
        .collect();
    if !fallback_ids.is_empty() {
        let got = get_objects::<Value>(
            &net.client,
            &net.api,
            &net.account,
            ty.jmap_name(),
            &fallback_ids,
            Some(&["messageId", "from", "subject", "sentAt", "to"]),
            &net.limits,
        )
        .map_err(Error::from)?;
        let by_id: HashMap<String, &Value> = got
            .list
            .iter()
            .filter_map(|v| jid(v).map(|i| (i, v)))
            .collect();
        for (v, slot) in target_min.iter().zip(indices.iter_mut()) {
            if let Some(full) = jid(v).and_then(|i| by_id.get(&i)) {
                *slot = server_index(full);
            }
        }
    }
    let target_keys: HashSet<EmailKey> = email_keys(&indices).into_iter().collect();

    let local: Vec<(i64, EmailRow)> = {
        let mut stmt = ctx
            .conn
            .prepare(EMAIL_SELECT)
            .map_err(|e| Error::Partial(e.to_string()))?;
        stmt.query_map([], |row| {
            let id: i64 = row.get(0)?;
            Ok((id, row_to_email(row)))
        })
        .and_then(|m| m.collect::<Result<Vec<_>, _>>())
        .map_err(|e| Error::Partial(e.to_string()))?
        .into_iter()
        .map(|(id, r)| Ok((id, r.map_err(Error::from)?)))
        .collect::<Result<_, Error>>()?
    };

    let local_indices: Vec<EmailIndex> = local
        .iter()
        .map(|(_, r)| index_from_json(&r.message_match))
        .collect();
    let local_keys = email_keys(&local_indices);

    let mut uploader = Uploader::new(net, &ctx.conn);
    for (i, key) in local_keys.iter().enumerate() {
        if target_keys.contains(key) {
            counts.skipped += 1;
            continue;
        }
        let (local_id, row) = &local[i];
        export_one(net, &mut uploader, maps, *local_id, row, counts, logger);
    }

    Ok(Plan::default())
}

/// Confirm that a target Email account is clean and return the exact Email
/// state to use as the first `ifInState` precondition. This is deliberately a
/// read-only request and is called before any export reconciliation can write.
pub(super) fn require_empty_target(net: &Net) -> Result<String, JmapError> {
    let initial_state = get_email_state(net)?;
    let mut req = Request::new();
    req.call(
        "Email/query",
        json!({
            "accountId": net.account,
            "calculateTotal": true,
            "limit": 0,
        }),
        "q",
    );
    req.fits(&net.limits)?;
    let response = req.send(&net.client, &net.api)?;
    if response.method_responses.len() != 1 {
        return Err(JmapError::malformed(
            "Email clean-target guard returned an unexpected number of method responses",
        ));
    }
    let query = response.by_call_id("q")?;
    check_method_error(query)?;
    if query.name != "Email/query" {
        return Err(JmapError::malformed(
            "Email clean-target guard did not return Email/query",
        ));
    }
    if query.args.get("accountId").and_then(Value::as_str) != Some(&net.account) {
        return Err(JmapError::malformed(
            "Email clean-target guard query response accountId does not match the target account",
        ));
    }
    let total = query
        .args
        .get("total")
        .and_then(Value::as_u64)
        .ok_or_else(|| JmapError::malformed("Email/query guard response has no total"))?;
    if total != 0 {
        return Err(JmapError::malformed(
            "batched Email/import requires an empty target Email account",
        ));
    }
    let final_state = get_email_state(net)?;
    if final_state != initial_state {
        return Err(JmapError::malformed(
            "Email state changed while checking that the target Email account is empty",
        ));
    }

    Ok(final_state)
}

fn get_email_state(net: &Net) -> Result<String, JmapError> {
    let mut req = Request::new();
    req.call(
        "Email/get",
        json!({ "accountId": net.account, "ids": [] }),
        "g",
    );
    req.fits(&net.limits)?;
    let response = req.send(&net.client, &net.api)?;
    if response.method_responses.len() != 1 {
        return Err(JmapError::malformed(
            "Email state read returned an unexpected number of method responses",
        ));
    }
    let get = response.first()?;
    check_method_error(get)?;
    if get.name != "Email/get" || get.call_id != "g" {
        return Err(JmapError::malformed(
            "Email state read did not return Email/get",
        ));
    }
    if get.args.get("accountId").and_then(Value::as_str) != Some(&net.account) {
        return Err(JmapError::malformed(
            "Email state response accountId does not match the target account",
        ));
    }
    get.args
        .get("state")
        .and_then(Value::as_str)
        .map(str::to_owned)
        .ok_or_else(|| JmapError::malformed("Email/get guard response has no state"))
}

#[derive(Clone)]
struct BatchEmail {
    cid: String,
    row: EmailRow,
    mailbox_ids: Map<String, Value>,
}

struct ImportOutcome {
    created: HashSet<String>,
    blob_not_found: HashSet<String>,
    new_state: String,
}

fn reconcile_batched(
    ctx: &Context,
    net: &Net,
    maps: &Maps,
    counts: &mut TypeCounts,
    logger: &Logger,
    configured_batch_size: usize,
    initial_state: &str,
) -> Result<Plan, Error> {
    let local = load_local_rows(ctx)?;
    let mut emails = Vec::with_capacity(local.len());
    for (local_id, row) in local {
        let mailbox_ids = build_mailbox_ids(&row, maps).ok_or_else(|| {
            Error::Partial(format!(
                "batched Email/import cannot resolve mailbox for local email {local_id}"
            ))
        })?;
        emails.push(BatchEmail {
            cid: format!("e{local_id}"),
            row,
            mailbox_ids,
        });
    }

    let server_cap = usize::try_from(net.limits.max_objects_in_set)
        .unwrap_or(usize::MAX)
        .max(1);
    let batch_size = configured_batch_size.min(server_cap);
    let total_batches = emails.len().div_ceil(batch_size);
    let mut state = initial_state.to_owned();
    let mut uploader = Uploader::new(net, &ctx.conn);

    for (index, batch) in emails.chunks(batch_size).enumerate() {
        if logger.enabled(LEVEL_PROGRESS) {
            eprintln!(
                "Email/import batch {}/{}: {} email(s)",
                index + 1,
                total_batches,
                batch.len()
            );
        }
        if net.dry_run {
            let _ = upload_batch(batch, &mut uploader)?;
            counts.created += batch.len() as u64;
            continue;
        }
        import_fitting_batch(
            net,
            batch,
            &mut uploader,
            &mut state,
            counts,
            logger,
            index + 1,
            total_batches,
            true,
        )?;
    }

    Ok(Plan::default())
}

fn load_local_rows(ctx: &Context) -> Result<Vec<(i64, EmailRow)>, Error> {
    let mut stmt = ctx
        .conn
        .prepare(&format!("{EMAIL_SELECT} ORDER BY id"))
        .map_err(|e| Error::Partial(e.to_string()))?;
    stmt.query_map([], |row| {
        let id: i64 = row.get(0)?;
        Ok((id, row_to_email(row)))
    })
    .and_then(|m| m.collect::<Result<Vec<_>, _>>())
    .map_err(|e| Error::Partial(e.to_string()))?
    .into_iter()
    .map(|(id, row)| Ok((id, row.map_err(Error::from)?)))
    .collect()
}

fn upload_batch(
    batch: &[BatchEmail],
    uploader: &mut Uploader<'_>,
) -> Result<Vec<(String, Value)>, Error> {
    batch
        .iter()
        .map(|email| {
            let blob = uploader
                .upload_with(email.row.blob_local_id, "message/rfc822")
                .map_err(Error::from)?;
            Ok((
                email.cid.clone(),
                import_item(
                    blob.0,
                    email.mailbox_ids.clone(),
                    build_keywords(&email.row),
                    &email.row.received_at,
                ),
            ))
        })
        .collect()
}

#[allow(clippy::too_many_arguments)]
fn import_fitting_batch(
    net: &Net,
    batch: &[BatchEmail],
    uploader: &mut Uploader<'_>,
    state: &mut String,
    counts: &mut TypeCounts,
    logger: &Logger,
    batch_number: usize,
    total_batches: usize,
    allow_blob_retry: bool,
) -> Result<(), Error> {
    let items = upload_batch(batch, uploader)?;
    if !batch_request_fits(net, &items, state)? {
        if batch.len() == 1 {
            return Err(Error::Partial(
                "a single Email/import item exceeds the server maxSizeRequest".to_owned(),
            ));
        }
        if logger.enabled(LEVEL_PROGRESS) {
            eprintln!(
                "Email/import batch {batch_number}/{total_batches}: splitting {} email(s) to fit maxSizeRequest",
                batch.len()
            );
        }
        let mid = batch.len() / 2;
        import_fitting_batch(
            net,
            &batch[..mid],
            uploader,
            state,
            counts,
            logger,
            batch_number,
            total_batches,
            allow_blob_retry,
        )?;
        return import_fitting_batch(
            net,
            &batch[mid..],
            uploader,
            state,
            counts,
            logger,
            batch_number,
            total_batches,
            allow_blob_retry,
        );
    }

    let outcome = send_batch_import(net, &items, state)?;
    counts.created += outcome.created.len() as u64;
    *state = outcome.new_state;
    if outcome.blob_not_found.is_empty() {
        return Ok(());
    }
    if !allow_blob_retry {
        return Err(Error::Partial(
            "Email/import still returned blobNotFound after a targeted re-upload".to_owned(),
        ));
    }
    if logger.enabled(LEVEL_PROGRESS) {
        eprintln!(
            "Email/import batch {batch_number}/{total_batches}: retrying {} blobNotFound email(s)",
            outcome.blob_not_found.len()
        );
    }
    let retry: Vec<BatchEmail> = batch
        .iter()
        .filter(|email| outcome.blob_not_found.contains(&email.cid))
        .cloned()
        .collect();
    for email in &retry {
        uploader.invalidate(email.row.blob_local_id);
    }
    import_fitting_batch(
        net,
        &retry,
        uploader,
        state,
        counts,
        logger,
        batch_number,
        total_batches,
        false,
    )
}

fn batch_request_fits(net: &Net, items: &[(String, Value)], state: &str) -> Result<bool, Error> {
    let (request, _) = build_batch_request(net, items, state)?;
    match request.fits(&net.limits) {
        Ok(()) => Ok(true),
        Err(JmapError::RequestTooLarge) => Ok(false),
        Err(error) => Err(Error::from(error)),
    }
}

fn send_batch_import(
    net: &Net,
    items: &[(String, Value)],
    state: &str,
) -> Result<ImportOutcome, Error> {
    let (req, expected) = build_batch_request(net, items, state)?;
    req.fits(&net.limits).map_err(Error::from)?;
    let response = req
        .send_no_retry(&net.client, &net.api)
        .map_err(Error::from)?;
    parse_batch_response(&net.account, state, &expected, &response).map_err(Error::from)
}

fn build_batch_request(
    net: &Net,
    items: &[(String, Value)],
    state: &str,
) -> Result<(Request, HashSet<String>), Error> {
    let mut expected = HashSet::with_capacity(items.len());
    let mut emails = Map::new();
    for (cid, item) in items {
        if !expected.insert(cid.clone()) {
            return Err(Error::Partial(format!(
                "batched Email/import has duplicate creation id {cid}"
            )));
        }
        emails.insert(cid.clone(), item.clone());
    }

    let mut req = Request::new();
    req.call(
        "Email/import",
        json!({
            "accountId": net.account,
            "ifInState": state,
            "emails": Value::Object(emails),
        }),
        "i",
    );
    Ok((req, expected))
}

fn parse_batch_response(
    account_id: &str,
    expected: &str,
    creation_ids: &HashSet<String>,
    response: &crate::jmap::request::Response,
) -> Result<ImportOutcome, JmapError> {
    if response.method_responses.len() != 1 {
        return Err(JmapError::malformed(
            "Email/import returned an unexpected number of method responses",
        ));
    }
    let method = response.first()?;
    check_method_error(method)?;
    if method.name != "Email/import" || method.call_id != "i" {
        return Err(JmapError::malformed(
            "Email/import returned an unexpected method response",
        ));
    }
    if method.args.get("accountId").and_then(Value::as_str) != Some(account_id) {
        return Err(JmapError::malformed(
            "Email/import response accountId does not match the target account",
        ));
    }
    match method.args.get("oldState") {
        None | Some(Value::Null) => {}
        Some(Value::String(old_state)) if old_state == expected => {}
        _ => {
            return Err(JmapError::malformed(
                "Email/import response oldState does not match ifInState",
            ));
        }
    }
    let new_state = method
        .args
        .get("newState")
        .and_then(Value::as_str)
        .map(str::to_owned)
        .ok_or_else(|| JmapError::malformed("Email/import response has no newState"))?;

    let created = match method.args.get("created") {
        Some(Value::Null) => None,
        Some(value) => Some(
            value
                .as_object()
                .ok_or_else(|| JmapError::malformed("Email/import created is not an object"))?,
        ),
        None => None,
    };
    let not_created = match method.args.get("notCreated") {
        Some(Value::Null) => None,
        Some(value) => Some(
            value
                .as_object()
                .ok_or_else(|| JmapError::malformed("Email/import notCreated is not an object"))?,
        ),
        None => None,
    };

    let mut seen = HashSet::with_capacity(creation_ids.len());
    let mut created_ids = HashSet::new();
    let mut blob_not_found = HashSet::new();
    if let Some(created) = created {
        for (cid, result) in created {
            if !result.is_object() {
                return Err(JmapError::malformed(
                    "Email/import created result is not an object",
                ));
            }
            validate_creation_id(cid, creation_ids, &mut seen)?;
            created_ids.insert(cid.clone());
        }
    }
    if let Some(not_created) = not_created {
        for (cid, error) in not_created {
            let error_type = error.get("type").and_then(Value::as_str).ok_or_else(|| {
                JmapError::malformed("Email/import notCreated result has no error type")
            })?;
            validate_creation_id(cid, creation_ids, &mut seen)?;
            if error_type != "blobNotFound" {
                return Err(JmapError::malformed(format!(
                    "Email/import {cid} was not created: {error_type}"
                )));
            }
            blob_not_found.insert(cid.clone());
        }
    }
    if seen.len() != creation_ids.len() {
        return Err(JmapError::malformed(
            "Email/import response omitted one or more creation ids",
        ));
    }
    if created_ids.is_empty() && new_state != expected {
        return Err(JmapError::malformed(
            "Email/import changed Email state without creating an email",
        ));
    }
    if !created_ids.is_empty() && new_state == expected {
        return Err(JmapError::malformed(
            "Email/import created emails without changing Email state",
        ));
    }
    Ok(ImportOutcome {
        created: created_ids,
        blob_not_found,
        new_state,
    })
}

fn validate_creation_id(
    cid: &str,
    expected: &HashSet<String>,
    seen: &mut HashSet<String>,
) -> Result<(), JmapError> {
    if !expected.contains(cid) {
        return Err(JmapError::malformed(format!(
            "Email/import response contains unexpected creation id {cid}"
        )));
    }
    if !seen.insert(cid.to_owned()) {
        return Err(JmapError::malformed(format!(
            "Email/import response contains duplicate creation id {cid}"
        )));
    }
    Ok(())
}

#[cfg(test)]
#[allow(clippy::items_after_test_module)]
mod tests {
    use super::*;
    use crate::jmap::request::{MethodCall, Response};

    fn response(name: &str, args: Value) -> Response {
        Response {
            method_responses: vec![MethodCall {
                name: name.to_owned(),
                args,
                call_id: "i".to_owned(),
            }],
        }
    }

    fn ids(values: &[&str]) -> HashSet<String> {
        values.iter().map(|value| (*value).to_owned()).collect()
    }

    #[test]
    fn batch_response_accepts_mixed_created_and_blob_not_found() {
        let outcome = parse_batch_response(
            "w",
            "s0",
            &ids(&["e1", "e2"]),
            &response(
                "Email/import",
                json!({
                    "accountId": "w",
                    "oldState": "s0",
                    "newState": "s1",
                    "created": {"e1": {"id": "E1"}},
                    "notCreated": {"e2": {"type": "blobNotFound"}},
                }),
            ),
        )
        .unwrap();
        assert_eq!(outcome.created, ids(&["e1"]));
        assert_eq!(outcome.blob_not_found, ids(&["e2"]));
        assert_eq!(outcome.new_state, "s1");
    }

    #[test]
    fn batch_response_accepts_not_created_null_for_successes() {
        let outcome = parse_batch_response(
            "w",
            "s0",
            &ids(&["e1", "e2"]),
            &response(
                "Email/import",
                json!({
                    "accountId": "w",
                    "oldState": "s0",
                    "newState": "s1",
                    "created": {"e1": {"id": "E1"}, "e2": {"id": "E2"}},
                    "notCreated": null,
                }),
            ),
        )
        .unwrap();
        assert_eq!(outcome.created, ids(&["e1", "e2"]));
        assert!(outcome.blob_not_found.is_empty());
    }

    #[test]
    fn batch_response_accepts_created_null_when_every_item_lacks_a_blob() {
        let outcome = parse_batch_response(
            "w",
            "s0",
            &ids(&["e1", "e2"]),
            &response(
                "Email/import",
                json!({
                    "accountId": "w",
                    "oldState": "s0",
                    "newState": "s0",
                    "created": null,
                    "notCreated": {
                        "e1": {"type": "blobNotFound"},
                        "e2": {"type": "blobNotFound"},
                    },
                }),
            ),
        )
        .unwrap();
        assert!(outcome.created.is_empty());
        assert_eq!(outcome.blob_not_found, ids(&["e1", "e2"]));
    }

    #[test]
    fn batch_response_accepts_absent_or_null_old_state_with_strict_accounting() {
        let success = parse_batch_response(
            "w",
            "s0",
            &ids(&["e1", "e2"]),
            &response(
                "Email/import",
                json!({
                    "accountId": "w",
                    "oldState": null,
                    "newState": "s1",
                    "created": {"e1": {"id": "E1"}, "e2": {"id": "E2"}},
                    "notCreated": null,
                }),
            ),
        )
        .unwrap();
        assert_eq!(success.created, ids(&["e1", "e2"]));
        assert_eq!(success.new_state, "s1");

        let missing = parse_batch_response(
            "w",
            "s0",
            &ids(&["e1", "e2"]),
            &response(
                "Email/import",
                json!({
                    "accountId": "w",
                    "oldState": null,
                    "newState": "s1",
                    "created": {"e1": {"id": "E1"}},
                    "notCreated": null,
                }),
            ),
        );
        assert!(
            matches!(missing, Err(JmapError::Malformed(message)) if message.contains("omitted"))
        );

        let omitted_success = parse_batch_response(
            "w",
            "s0",
            &ids(&["e1"]),
            &response(
                "Email/import",
                json!({
                    "accountId": "w",
                    "newState": "s1",
                    "created": {"e1": {"id": "E1"}},
                    "notCreated": null,
                }),
            ),
        )
        .unwrap();
        assert_eq!(omitted_success.created, ids(&["e1"]));

        let omitted = parse_batch_response(
            "w",
            "s0",
            &ids(&["e1", "e2"]),
            &response(
                "Email/import",
                json!({
                    "accountId": "w",
                    "newState": "s1",
                    "created": {"e1": {"id": "E1"}},
                    "notCreated": null,
                }),
            ),
        );
        assert!(
            matches!(omitted, Err(JmapError::Malformed(message)) if message.contains("omitted"))
        );
    }

    #[test]
    fn batch_response_rejects_missing_unexpected_and_duplicate_ids() {
        let missing = parse_batch_response(
            "w",
            "s0",
            &ids(&["e1", "e2"]),
            &response(
                "Email/import",
                json!({"accountId":"w", "oldState":"s0", "newState":"s1",
                    "created":{"e1":{"id":"E1"}}}),
            ),
        );
        assert!(
            matches!(missing, Err(JmapError::Malformed(message)) if message.contains("omitted"))
        );

        let unexpected = parse_batch_response(
            "w",
            "s0",
            &ids(&["e1"]),
            &response(
                "Email/import",
                json!({"accountId":"w", "oldState":"s0", "newState":"s1",
                    "created":{"e2":{"id":"E2"}}}),
            ),
        );
        assert!(
            matches!(unexpected, Err(JmapError::Malformed(message)) if message.contains("unexpected"))
        );

        let duplicate = parse_batch_response(
            "w",
            "s0",
            &ids(&["e1"]),
            &response(
                "Email/import",
                json!({"accountId":"w", "oldState":"s0", "newState":"s1",
                    "created":{"e1":{"id":"E1"}},
                    "notCreated":{"e1":{"type":"blobNotFound"}}}),
            ),
        );
        assert!(
            matches!(duplicate, Err(JmapError::Malformed(message)) if message.contains("duplicate"))
        );
    }

    #[test]
    fn batch_response_rejects_a_state_mismatch_method_error() {
        let result = parse_batch_response(
            "w",
            "s0",
            &ids(&["e1"]),
            &response("error", json!({"type":"stateMismatch"})),
        );
        assert!(matches!(
            result,
            Err(JmapError::Method { error_type, .. }) if error_type == "stateMismatch"
        ));
    }

    #[test]
    fn import_item_preserves_email_metadata() {
        let mut mailbox_ids = Map::new();
        mailbox_ids.insert("mailbox".to_owned(), Value::Bool(true));
        let mut keywords = Map::new();
        keywords.insert("$seen".to_owned(), Value::Bool(true));
        let item = import_item(
            "blob".to_owned(),
            mailbox_ids.clone(),
            keywords.clone(),
            "2020-02-03T04:05:06Z",
        );
        assert_eq!(item["mailboxIds"], Value::Object(mailbox_ids));
        assert_eq!(item["keywords"], Value::Object(keywords));
        assert_eq!(item["receivedAt"], "2020-02-03T04:05:06Z");
    }
}

fn build_mailbox_ids(row: &EmailRow, maps: &Maps) -> Option<Map<String, Value>> {
    let mut mids = Map::new();
    for ml in &row.mailbox_locals {
        let t = maps.target(ObjectType::Mailbox, *ml)?;
        mids.insert(t.0, Value::Bool(true));
    }
    Some(mids)
}

fn build_keywords(row: &EmailRow) -> Map<String, Value> {
    let mut kw = Map::new();
    for k in &row.keywords {
        kw.insert(k.clone(), Value::Bool(true));
    }
    kw
}

fn import_item(
    blob: String,
    mids: Map<String, Value>,
    kw: Map<String, Value>,
    received_at: &str,
) -> Value {
    json!({
        "blobId": blob,
        "mailboxIds": Value::Object(mids),
        "keywords": Value::Object(kw),
        "receivedAt": received_at,
    })
}

fn export_one(
    net: &Net,
    uploader: &mut Uploader,
    maps: &Maps,
    local_id: i64,
    row: &EmailRow,
    counts: &mut TypeCounts,
    logger: &Logger,
) {
    let cid = format!("e{local_id}");
    let mids = match build_mailbox_ids(row, maps) {
        Some(m) => m,
        None => {
            logger.warn(&format!(
                "email local {local_id} skipped: mailbox not on target"
            ));
            counts.failed += 1;
            return;
        }
    };
    let blob = match uploader.upload_with(row.blob_local_id, "message/rfc822") {
        Ok(b) => b.0,
        Err(e) => {
            logger.warn(&format!("email blob upload failed: {e}"));
            counts.failed += 1;
            return;
        }
    };
    if net.dry_run {
        counts.created += 1;
        return;
    }
    let item = import_item(blob, mids, build_keywords(row), &row.received_at);
    match send_single_import(net, &cid, item) {
        Ok(SingleImport::Created) => counts.created += 1,
        Ok(SingleImport::Skipped) => counts.skipped += 1,
        Ok(SingleImport::NotCreated { error_type, .. }) if error_type == "blobNotFound" => {
            retry_after_reupload(net, uploader, maps, &cid, row, counts, logger);
        }
        Ok(SingleImport::NotCreated { detail, .. }) => {
            logger.warn(&format!("Email/import {cid} failed: {detail}"));
            counts.failed += 1;
        }
        Err(e) => {
            logger.warn(&format!("Email/import {cid} send failed: {e}"));
            counts.failed += 1;
        }
    }
}

fn retry_after_reupload(
    net: &Net,
    uploader: &mut Uploader,
    maps: &Maps,
    cid: &str,
    row: &EmailRow,
    counts: &mut TypeCounts,
    logger: &Logger,
) {
    uploader.invalidate(row.blob_local_id);
    let blob = match uploader.upload_with(row.blob_local_id, "message/rfc822") {
        Ok(b) => b.0,
        Err(e) => {
            logger.warn(&format!("Email/import {cid}: blob re-upload failed: {e}"));
            counts.failed += 1;
            return;
        }
    };
    let mids = match build_mailbox_ids(row, maps) {
        Some(m) => m,
        None => {
            logger.warn(&format!(
                "Email/import {cid} skipped: mailbox not on target"
            ));
            counts.failed += 1;
            return;
        }
    };
    let item = import_item(blob, mids, build_keywords(row), &row.received_at);
    match send_single_import(net, cid, item) {
        Ok(SingleImport::Created) => counts.created += 1,
        Ok(SingleImport::Skipped) => counts.skipped += 1,
        Ok(SingleImport::NotCreated { detail, .. }) => {
            logger.warn(&format!(
                "Email/import {cid} failed after blob re-upload: {detail}"
            ));
            counts.failed += 1;
        }
        Err(e) => {
            logger.warn(&format!(
                "Email/import {cid} send failed after blob re-upload: {e}"
            ));
            counts.failed += 1;
        }
    }
}

enum SingleImport {
    Created,
    Skipped,
    NotCreated { error_type: String, detail: String },
}

fn send_single_import(net: &Net, cid: &str, item: Value) -> Result<SingleImport, JmapError> {
    let mut emails = Map::new();
    emails.insert(cid.to_owned(), item);
    let mut req = Request::new();
    req.call(
        "Email/import",
        json!({ "accountId": net.account, "emails": Value::Object(emails) }),
        "i",
    );
    req.fits(&net.limits)?;
    let resp = req.send(&net.client, &net.api)?;
    let mr = resp.first()?;
    check_method_error(mr)?;
    if let Some(err) = mr
        .args
        .get("notCreated")
        .and_then(Value::as_object)
        .and_then(|nc| nc.get(cid))
    {
        let error_type = err
            .get("type")
            .and_then(Value::as_str)
            .unwrap_or("")
            .to_owned();
        if error_type == "alreadyExists" {
            return Ok(SingleImport::Skipped);
        }
        return Ok(SingleImport::NotCreated {
            error_type,
            detail: err.to_string(),
        });
    }
    if mr
        .args
        .get("created")
        .and_then(Value::as_object)
        .is_some_and(|c| !c.is_empty())
    {
        return Ok(SingleImport::Created);
    }
    Ok(SingleImport::NotCreated {
        error_type: String::new(),
        detail: format!("Email/import returned neither created nor notCreated for {cid}"),
    })
}
