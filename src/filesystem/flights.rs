use super::*;
use tokio::sync::watch;

#[derive(Clone, PartialEq, Eq, PartialOrd, Ord)]
pub(super) enum Key {
    Lookup(u64, u64, Arc<str>),
    Page(u64, u64, Arc<str>, usize),
}

#[derive(Clone, Copy)]
pub(super) enum ColdResult {
    Missing,
    Found(u64, Instant),
}

type Sender = watch::Sender<Option<ColdResult>>;

/// Entries exist only for the lifetime of a cold request. No retained results.
#[derive(Default)]
pub(super) struct Flights(Mutex<BTreeMap<Key, Sender>>);

pub(super) struct Owner<'a> {
    flights: &'a Flights,
    key: Key,
    pub(super) outcome: Option<ColdResult>,
    _charge: crate::metadata_budget::MetadataCharge,
}

impl Flights {
    pub(super) fn enter(
        &self,
        key: Key,
        metadata: &crate::metadata_budget::MetadataBudget,
    ) -> std::result::Result<Option<Owner<'_>>, watch::Receiver<Option<ColdResult>>> {
        let mut flights = self.0.lock().unwrap();
        if let Some(active) = flights.get(&key) {
            return Err(active.subscribe());
        }
        let Ok(charge) = metadata.charge_with(|| {
            let name = match &key {
                Key::Lookup(_, _, name) | Key::Page(_, _, name, _) => name,
            };
            name.len() + size_of::<(Key, Sender)>() + crate::metadata_budget::LINKS
        }) else {
            // Sharing is optional. Fall through to an independent request if
            // only the registry would exceed the limit.
            return Ok(None);
        };
        flights.insert(key.clone(), watch::channel(None).0);
        Ok(Some(Owner {
            flights: self,
            key,
            outcome: None,
            _charge: charge,
        }))
    }
}

impl Drop for Owner<'_> {
    fn drop(&mut self) {
        // Closing the channel also wakes page waiters and cancelled lookups.
        let sender = self.flights.0.lock().unwrap().remove(&self.key);
        if let Some(sender) = sender
            && self.outcome.is_some()
        {
            let _ = sender.send(self.outcome);
        }
    }
}
