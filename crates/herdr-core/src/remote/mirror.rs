//! Remote terminal snapshots and ordered event patches.

use super::*;

#[cfg(test)]
mod compat;

/// A downgraded hello is already enough to invalidate facts. Waiting for its
/// inventory would leave old Done/checkout facts visible during a stalled call.
pub(super) fn capabilities(core: &Core, st: &mut State, m: &Machine, features: &[String]) {
    let wanted = ["repository_facts", "record_activity", "ended_by"];
    if wanted.iter().all(|wanted| features.iter().any(|f| f == wanted)) {
        return;
    }
    let mut changed = Vec::new();
    if let Some(records) = st.mirrors.get_mut(&m.id) {
        let mut total_bytes = 0usize;
        for (address, record) in records {
            let was = record.clone();
            supported(record, features);
            total_bytes = total_bytes.saturating_add(json_bytes(record));
            if *record != was {
                changed.push((address.clone(), record.clone(), was));
            }
        }
        st.mirror_bytes.insert(m.id.clone(), total_bytes);
    }
    for (address, record, was) in changed {
        core.deliver(st, "created", &address, record.clone(), &record, Some(&was));
    }
}

/// Optional origin facts need support at every hop. Only inspect protocol
/// envelopes: document values and user labels are opaque.
pub(super) fn supported(value: &mut Value, features: &[String]) {
    if let Some(values) = value.as_array_mut() {
        for value in values {
            supported(value, features);
        }
        return;
    }
    let Some(object) = value.as_object_mut() else { return };
    if object.get("address").is_some_and(Value::is_string) && !features.iter().any(|f| f == "repository_facts") {
        object.remove("repository");
    }
    if object.get("address").is_some_and(Value::is_string) && !features.iter().any(|f| f == "record_activity") {
        object.remove("activity");
    }
    // Said who ended it (fork).
    if object.get("address").is_some_and(Value::is_string) && !features.iter().any(|f| f == "ended_by") {
        object.remove("ended_by");
    }
    for key in ["terminals", "terminal", "record"] {
        if let Some(value) = object.get_mut(key) {
            supported(value, features);
        }
    }
}

/// A machine's terminals now (after a connect, or after it says we missed
/// some): subscribers here hear what appeared, changed or went.
pub(super) fn mirror_replace(core: &Core, m: &Machine, terminals: Vec<Value>) {
    let mut st = core.lock();
    let Some(name) = st.machines.iter().find(|current| current.id == m.id).map(|m| m.name.clone()) else { return };
    let mut fresh = std::collections::BTreeMap::new();
    let mut total_bytes = 0usize;
    for t in terminals {
        if m.is_network() && fresh.len() >= MAX_MIRROR_TERMINALS {
            break;
        }
        if !t.is_object() {
            continue;
        }
        // Only bare local terminal IDs from this peer; never accept a `/`-qualified
        // address that could localize to this core or a third machine.
        let Some(raw) = t["address"].as_str().filter(|a| crate::terminals::parse_id(a).is_some()) else {
            continue;
        };
        let address = format!("{name}/{raw}");
        let mut t = localize_in(core, &st, &name, &[], t);
        t["address"] = address.clone().into();
        let entry_bytes = json_bytes(&t);
        if m.is_network() && total_bytes.saturating_add(entry_bytes) > MAX_MIRROR_TOTAL_BYTES {
            break;
        }
        total_bytes += entry_bytes;
        fresh.insert(address, t);
    }
    let old = st.mirrors.remove(&m.id).unwrap_or_default();
    for (address, record) in old.iter().filter(|(a, _)| !fresh.contains_key(*a)) {
        core.deliver(&mut st, "removed", address, json!({}), record, Some(record));
    }
    for (address, record) in fresh.iter().filter(|(a, r)| old.get(*a) != Some(*r)) {
        core.deliver(&mut st, "created", address, record.clone(), record, None);
    }
    st.mirror_bytes.insert(m.id.clone(), total_bytes);
    st.mirrors.insert(m.id.clone(), fresh);
}

pub fn rename_mirror(core: &Core, st: &mut State, id: &str, old: &str, new: &str) {
    let Some(records) = st.mirrors.remove(id) else { return };
    let mut renamed = std::collections::BTreeMap::new();
    let mut total_bytes = 0usize;
    for record in records.values() {
        let mut record = record.clone();
        map_addresses(&mut record, &|s| match s.split_once('/') {
            Some((prefix, rest)) if prefix == old => format!("{new}/{rest}"),
            _ => s.to_owned(),
        });
        let address = record["address"].as_str().unwrap_or_default().to_owned();
        total_bytes = total_bytes.saturating_add(json_bytes(&record));
        renamed.insert(address, record);
    }
    st.mirror_bytes.insert(id.to_owned(), total_bytes);
    st.mirrors.insert(id.to_owned(), renamed.clone());
    for (address, record) in records {
        core.deliver(st, "removed", &address, json!({}), &record, Some(&record));
    }
    for (address, record) in renamed {
        core.deliver(st, "created", &address, record.clone(), &record, None);
    }
}

/// Event lines from a machine: applied to its mirror, passed on as seen from here.
/// Returns `false` if the peer exceeded the line buffer limit so the line is closed.
pub(super) fn mirror_events(core: &Core, m: &Machine, line: &Line, payload: &[u8]) -> bool {
    let lines: Vec<Vec<u8>> = {
        let mut mirror = lock(&line.mirror);
        if m.is_network() && mirror.2.len().saturating_add(payload.len()) > MAX_MIRROR_LINE_BYTES {
            mirror.2.clear();
            return false;
        }
        mirror.2.extend_from_slice(payload);
        let whole = mirror.2.iter().rposition(|b| *b == b'\n').map_or(0, |at| at + 1);
        let done: Vec<u8> = mirror.2.drain(..whole).collect();
        done.split(|b| *b == b'\n').filter(|l| !l.is_empty()).map(<[u8]>::to_vec).collect()
    };
    for l in lines {
        let Ok(mut msg) = serde_json::from_slice::<Value>(&l) else { continue };
        match msg["method"].as_str() {
            Some("event") => {
                if msg["params"]["type"] == "repository" && !line.features.iter().any(|f| f == "repository_facts") {
                    continue;
                }
                if !line.features.iter().any(|f| f == "record_activity") {
                    if msg["params"]["type"] == "activity" {
                        continue;
                    }
                    if msg["params"]["type"] == "status"
                        && let Some(data) = msg["params"]["data"].as_object_mut()
                    {
                        data.remove("activity");
                    }
                }
                supported(&mut msg["params"]["data"], &line.features);
                mirror_event(core, m, msg["params"].clone());
            }
            Some("missed") => {
                supported(&mut msg["params"], &line.features);
                mirror_replace(core, m, msg["params"]["terminals"].as_array().cloned().unwrap_or_default());
                core.documents_missed(&mut core.lock());
            }
            _ => {}
        }
    }
    true
}

pub(super) fn mirror_event(core: &Core, m: &Machine, p: Value) {
    let mut st = core.lock();
    let Some(name) = st.machines.iter().find(|current| current.id == m.id).map(|m| m.name.clone()) else { return };
    let kind = p["type"].as_str().unwrap_or_default().to_owned();
    if kind == "doc" {
        // Only this machine, not docs it in turn watches on a third core.
        if p.get("machine").is_none() {
            let data = p["data"].clone();
            let doc = data["name"].as_str().unwrap_or_default().to_string();
            core.doc_event(&mut st, &doc, data, Some(&name));
        }
        return;
    }
    // Reject spoofed `/`-containing addresses before localization: a peer may
    // only report events for its own bare `tN` terminals.
    let Some(raw) = p["terminal"].as_str().filter(|a| crate::terminals::parse_id(a).is_some()) else {
        return;
    };
    let address = format!("{name}/{raw}");
    let p = localize_in(core, &st, &name, &[], p);
    let mut data = p["data"].clone();
    let used_bytes = st.mirror_bytes.get(&m.id).copied().unwrap_or(0);
    let (record, was, next_bytes) = {
        let mirror = st.mirrors.entry(m.id.clone()).or_default();
        match kind.as_str() {
            "created" | "restarted" => {
                if !data.is_object() {
                    return;
                }
                if m.is_network() && !mirror.contains_key(&address) && mirror.len() >= MAX_MIRROR_TERMINALS {
                    return;
                }
                data["address"] = address.clone().into();
                let prev_bytes = mirror.get(&address).map_or(0, json_bytes);
                let add_bytes = json_bytes(&data);
                let next = used_bytes.saturating_sub(prev_bytes).saturating_add(add_bytes);
                if m.is_network() && next > MAX_MIRROR_TOTAL_BYTES {
                    return;
                }
                mirror.insert(address.clone(), data.clone());
                (data.clone(), None, next)
            }
            "removed" => match mirror.remove(&address) {
                Some(record) => {
                    let next = used_bytes.saturating_sub(json_bytes(&record));
                    (record.clone(), Some(record), next)
                }
                None => return,
            },
            _ => {
                if !data.is_object() && kind != "foreground" {
                    return;
                }
                let Some(record) = mirror.get_mut(&address) else { return };
                let was = record.clone();
                let prev_bytes = json_bytes(&was);
                let mut updated = was.clone();
                apply(&mut updated, &kind, &data);
                let next = used_bytes.saturating_sub(prev_bytes).saturating_add(json_bytes(&updated));
                if m.is_network() && next > MAX_MIRROR_TOTAL_BYTES {
                    return;
                }
                *record = updated.clone();
                (updated, Some(was), next)
            }
        }
    };
    st.mirror_bytes.insert(m.id.clone(), next_bytes);
    core.deliver(&mut st, &kind, &address, data, &record, was.as_ref());
}

/// An event's change, applied to a terminal record (see schema/README.md).
pub(super) fn apply(record: &mut Value, kind: &str, data: &Value) {
    let set = |record: &mut Value, keys: &[&str]| keys.iter().for_each(|k| record[*k] = data[*k].clone());
    match kind {
        "finished" | "lost" => {
            record["state"] = if kind == "lost" { "live" } else { "finished" }.into();
            if kind == "lost" {
                record["pid"] = Value::Null;
            }
            set(record, &["reason", "exit_code", "signal", "finished_ms"]);
            // Who ended it (fork): absent after a program exited by itself.
            if let Some(by) = data.get("ended_by") {
                record["ended_by"] = by.clone();
            } else if let Some(object) = record.as_object_mut() {
                object.remove("ended_by");
            }
            record.as_object_mut().map(|r| r.remove("foreground"));
        }
        "status" => {
            set(record, &["status", "records", "reported"]);
            // Older cores omit the timestamp. Keep the last one they supplied in a full record.
            if let Some(status_ms) = data.get("status_ms") {
                record["status_ms"] = status_ms.clone();
            }
            if data.get("activity").is_some() {
                set(record, &["activity"]);
            }
        }
        "activity" if data.get("activity").is_some() => set(record, &["activity"]),
        "turn" => set(record, &["turn"]),
        "title" => set(record, &["title"]),
        "labels" => set(record, &["labels"]),
        "keep" => set(record, &["keep"]),
        "size" => set(record, &["cols", "rows"]),
        "foreground" => record["foreground"] = data.clone(),
        "repository" if data.get("repository").is_some() => set(record, &["repository"]),
        _ => {}
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn unsupported_facts_are_removed_only_from_terminal_envelopes() {
        let original = json!({"terminals":[{"address":"t1","repository":{"branch":"old"},
            "labels":{"repository":"ordinary"}}],"value":{"repository":"document"}});
        let mut old = original.clone();
        supported(&mut old, &[]);
        assert!(old["terminals"][0].get("repository").is_none());
        assert_eq!(old["terminals"][0]["labels"]["repository"], "ordinary");
        assert_eq!(old["value"]["repository"], "document");
        let mut new = original.clone();
        supported(&mut new, &["repository_facts".into()]);
        assert_eq!(new, original);
    }
}
