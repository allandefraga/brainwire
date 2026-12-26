//! A spilled group whose lists or DISTINCT sets are long goes to disk in pieces of about
//! [`PIECE`] bytes, so neither its write nor its read needs a second copy of it in memory. The
//! merge folds the pieces like partial groups of the same key, in the order they were written.
use super::*;

const PIECE: usize = 1 << 20;

enum Rest {
    Whole(Option<AggState>),
    /// The values of a list, and whether a DISTINCT set holds the same ones.
    Values(std::vec::IntoIter<Val>, fn(Vec<Val>) -> AggState, bool),
    Numbers(std::vec::IntoIter<f64>),
    /// The values of a DISTINCT set under another aggregate: the merge folds in each of them, so
    /// the first piece has none.
    Set(String, bool, std::collections::hash_set::IntoIter<Key>),
}

fn bytes(state: &AggState, set: &Option<HashSet<Key>>) -> usize {
    let list = match state {
        AggState::Collect(items) | AggState::Discrete(items) => items.iter().map(Val::bytes).sum(),
        AggState::Stdev(items) => 8 * items.len(),
        _ => 0,
    };
    let set = set.iter().flatten().map(|key| key.0[0].bytes());
    list + set.sum::<usize>()
}

fn take(values: &mut impl Iterator<Item = Val>) -> Vec<Val> {
    let (mut piece, mut held) = (vec![], 0);
    while held < PIECE {
        let Some(value) = values.next() else { break };
        held += value.bytes();
        piece.push(value);
    }
    piece
}

impl Rest {
    fn of(state: AggState, set: Option<HashSet<Key>>, spec: &AggSpec) -> Self {
        match (state, set) {
            (AggState::Collect(items), set) => {
                Self::Values(items.into_iter(), AggState::Collect, set.is_some())
            }
            (_, Some(set)) => Self::Set(spec.func.clone(), true, set.into_iter()),
            (AggState::Discrete(items), None) => {
                Self::Values(items.into_iter(), AggState::Discrete, false)
            }
            (AggState::Stdev(items), None) => Self::Numbers(items.into_iter()),
            (state, None) => Self::Whole(Some(state)),
        }
    }
    fn piece(&mut self, spec: &AggSpec) -> (AggState, Option<HashSet<Key>>) {
        let set = |values: Vec<Val>| values.into_iter().map(|v| Key(vec![v])).collect();
        match self {
            Self::Whole(state) => (state.take().unwrap_or_else(|| initial(&spec.func)), None),
            Self::Values(items, list, distinct) => {
                let values = take(items);
                let seen = distinct.then(|| set(values.clone()));
                (list(values), seen)
            }
            Self::Numbers(items) => {
                let numbers = items.by_ref().take(PIECE / 8).collect();
                (AggState::Stdev(numbers), None)
            }
            Self::Set(func, first, keys) => {
                let values = if std::mem::take(first) {
                    vec![]
                } else {
                    take(&mut keys.by_ref().filter_map(|key| key.0.into_iter().next()))
                };
                (initial(func), Some(set(values)))
            }
        }
    }
    fn is_empty(&self) -> bool {
        match self {
            Self::Whole(state) => state.is_none(),
            Self::Values(items, ..) => items.len() == 0,
            Self::Numbers(items) => items.len() == 0,
            Self::Set(_, first, keys) => !first && keys.len() == 0,
        }
    }
}

pub(super) fn write(
    writer: &mut spill::Writer,
    key: &Key,
    group: (u64, Vec<AggState>, Vec<Option<HashSet<Key>>>),
    aggs: &[AggSpec],
) -> Result<(), ExecError> {
    let (first, states, seen) = group;
    let mut record = |states: &[AggState], seen: &[Option<HashSet<Key>>]| {
        writer.record(|out| {
            spill::put_vals(out, &key.0);
            spill::put_u64(out, first);
            encode_states(out, states, seen);
        })
    };
    let total: usize = states.iter().zip(&seen).map(|(s, set)| bytes(s, set)).sum();
    if total <= PIECE {
        return record(&states, &seen);
    }
    let mut rest: Vec<_> = states
        .into_iter()
        .zip(seen)
        .zip(aggs)
        .map(|((state, set), spec)| Rest::of(state, set, spec))
        .collect();
    loop {
        let (states, seen): (Vec<_>, Vec<_>) = rest
            .iter_mut()
            .zip(aggs)
            .map(|(rest, spec)| rest.piece(spec))
            .unzip();
        record(&states, &seen)?;
        if rest.iter().all(Rest::is_empty) {
            return Ok(());
        }
    }
}
