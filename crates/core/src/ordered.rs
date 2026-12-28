//! Maps and sorts for the core's own state, which add little code for each
//! type they hold: the standard library's are compiled again for each one,
//! and were a fifth of the wasm module.

use std::borrow::Borrow;
use std::ops::Deref;

/// A map in the order of its keys, kept as a sorted list. Adding a key after
/// the last is as cheap as a push, and one before it moves those after it, so
/// it is for maps that stay small or whose keys mostly come in order.
#[derive(Clone, Debug, PartialEq)]
pub(crate) struct Map<K, V>(Vec<(K, V)>);

impl<K, V> Default for Map<K, V> {
    fn default() -> Self {
        Self(Vec::new())
    }
}

/// The entries, in the order of their keys.
impl<K, V> Deref for Map<K, V> {
    type Target = [(K, V)];

    fn deref(&self) -> &Self::Target {
        &self.0
    }
}

impl<K: Ord, V> Map<K, V> {
    /// Returns where the key's entry is, or where it would go.
    fn at<Q: Ord + ?Sized>(&self, key: &Q) -> Result<usize, usize>
    where
        K: Borrow<Q>,
    {
        match self.0.last() {
            Some((last, _)) if last.borrow() < key => Err(self.0.len()),
            _ => self.0.binary_search_by(|(k, _)| k.borrow().cmp(key)),
        }
    }

    pub(crate) fn get<Q: Ord + ?Sized>(&self, key: &Q) -> Option<&V>
    where
        K: Borrow<Q>,
    {
        self.at(key).ok().map(|at| &self.0[at].1)
    }

    pub(crate) fn get_mut<Q: Ord + ?Sized>(&mut self, key: &Q) -> Option<&mut V>
    where
        K: Borrow<Q>,
    {
        self.at(key).ok().map(|at| &mut self.0[at].1)
    }

    pub(crate) fn contains_key<Q: Ord + ?Sized>(&self, key: &Q) -> bool
    where
        K: Borrow<Q>,
    {
        self.at(key).is_ok()
    }

    /// Sets the key's value and returns the one it had.
    pub(crate) fn insert(&mut self, key: K, value: V) -> Option<V> {
        match self.at(&key) {
            Ok(at) => Some(std::mem::replace(&mut self.0[at].1, value)),
            Err(at) => {
                self.0.insert(at, (key, value));
                None
            }
        }
    }

    pub(crate) fn remove<Q: Ord + ?Sized>(&mut self, key: &Q) -> Option<V>
    where
        K: Borrow<Q>,
    {
        self.at(key).ok().map(|at| self.0.remove(at).1)
    }

    /// Returns the key's value, which is its default when it has none.
    pub(crate) fn or_default(&mut self, key: K) -> &mut V
    where
        V: Default,
    {
        let at = self.at(&key).unwrap_or_else(|at| {
            self.0.insert(at, (key, V::default()));
            at
        });
        &mut self.0[at].1
    }

    pub(crate) fn retain(&mut self, mut keep: impl FnMut(&K, &V) -> bool) {
        self.0.retain(|(key, value)| keep(key, value));
    }

    pub(crate) fn clear(&mut self) {
        self.0.clear();
    }

    pub(crate) fn keys(&self) -> impl ExactSizeIterator<Item = &K> {
        self.0.iter().map(|(key, _)| key)
    }

    pub(crate) fn values(&self) -> impl ExactSizeIterator<Item = &V> {
        self.0.iter().map(|(_, value)| value)
    }
}

impl<K: Ord, V> Extend<(K, V)> for Map<K, V> {
    fn extend<I: IntoIterator<Item = (K, V)>>(&mut self, entries: I) {
        for (key, value) in entries {
            self.insert(key, value);
        }
    }
}

impl<K: Ord, V> FromIterator<(K, V)> for Map<K, V> {
    fn from_iter<I: IntoIterator<Item = (K, V)>>(entries: I) -> Self {
        let mut map = Self::default();
        map.extend(entries);
        map
    }
}

impl<K, V> IntoIterator for Map<K, V> {
    type Item = (K, V);
    type IntoIter = std::vec::IntoIter<(K, V)>;

    fn into_iter(self) -> Self::IntoIter {
        self.0.into_iter()
    }
}

/// Sorts `items` by a number, keeping the order of those with the same one.
pub(crate) fn sort_by_number<T>(items: &mut [T], number: impl Fn(&T) -> u64) {
    let mut order = Vec::with_capacity(items.len());
    for (at, item) in items.iter().enumerate() {
        order.push((number(item), at));
    }
    sort_numbers(&mut order);
    // Swaps each item into its place. A place already filled holds an item
    // that was swapped to where the order says that place's own one went.
    for place in 0..items.len() {
        let mut from = order[place].1;
        while from < place {
            from = order[from].1;
        }
        items.swap(place, from);
    }
}

fn sort_numbers(order: &mut [(u64, usize)]) {
    if !order.is_sorted() {
        order.sort_unstable();
    }
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeMap;

    use super::{Map, sort_by_number};

    /// Numbers below `below` that look random and are the same in each run.
    fn numbers(seed: u64, count: usize, below: u64) -> Vec<u64> {
        let mut state = seed;
        let next = |_| {
            state = state
                .wrapping_mul(6_364_136_223_846_793_005)
                .wrapping_add(1_442_695_040_888_963_407);
            (state >> 33) % below
        };
        (0..count).map(next).collect()
    }

    #[test]
    fn a_map_answers_as_a_btree_map() {
        for seed in 0..20 {
            let mut map = Map::default();
            let mut want = BTreeMap::new();
            for (i, n) in numbers(seed, 400, 90).into_iter().enumerate() {
                let key = n % 30;
                match n / 30 {
                    0 => assert_eq!(map.insert(key, i), want.insert(key, i)),
                    1 => assert_eq!(map.remove(&key), want.remove(&key)),
                    _ => {
                        *map.or_default(key) += i;
                        *want.entry(key).or_default() += i;
                    }
                }
                assert_eq!(map.get(&key), want.get(&key));
                assert_eq!(map.contains_key(&key), want.contains_key(&key));
                assert!(map.keys().eq(want.keys()) && map.values().eq(want.values()));
            }
        }
    }

    #[test]
    fn items_are_sorted_as_the_stable_sort_does() {
        for seed in 0..50 {
            let items = numbers(seed, seed as usize * 3, 20);
            let mut items: Vec<_> = items.into_iter().zip(0..).collect();
            let mut want = items.clone();
            want.sort_by_key(|(n, _)| *n);
            sort_by_number(&mut items, |(n, _)| *n);
            assert_eq!(items, want);
        }
    }
}
