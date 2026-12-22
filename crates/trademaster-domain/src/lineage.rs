//! Follows an item stack through splits, merges, and crafts, backwards to everything it came
//! from and forwards to everything it became.
//!
//! Stacks keep their ID when part of them is split off or merged in, so a related stack is only
//! relevant for part of its life: before the link for an ancestor, after it for a descendant.

use crate::events::EventType;
use crate::ids::InstanceId;
use chrono::{DateTime, Utc};
use serde_json::Value;
use std::collections::BTreeMap;

/// Most stacks a lineage follows before it is reported as truncated.
pub const MAX_LINEAGE_ITEMS: usize = 1_000;

/// One event through which units moved from some stacks into others.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LineageLink {
    /// When it happened.
    pub occurred_at: DateTime<Utc>,
    /// Stacks the units came from.
    pub inputs: Vec<InstanceId>,
    /// Stacks the units went to.
    pub outputs: Vec<InstanceId>,
}

impl LineageLink {
    /// Reads the link recorded by a split, merge, or craft event; `None` for other events.
    pub fn from_event(
        event_type: EventType,
        occurred_at: DateTime<Utc>,
        state_before: Option<&Value>,
        state_after: Option<&Value>,
    ) -> Option<Self> {
        let id = |state: Option<&Value>, pointer: &str| {
            state?
                .pointer(pointer)?
                .as_str()?
                .parse::<InstanceId>()
                .ok()
        };
        let ids = |field: &str| -> Vec<InstanceId> {
            state_after
                .and_then(|state| state.get(field)?.as_array())
                .into_iter()
                .flatten()
                .filter_map(|entry| id(Some(entry), "/instance_id"))
                .collect()
        };
        let (inputs, outputs) = match event_type {
            EventType::ItemSplit => (
                vec![id(state_after, "/parent_instance_id")?],
                vec![id(state_after, "/child/instance_id")?],
            ),
            EventType::ItemMerged => (
                vec![id(state_before, "/source/instance_id")?],
                vec![id(state_before, "/target/instance_id")?],
            ),
            EventType::ItemCrafted => (ids("consumed"), ids("minted_outputs")),
            _ => return None,
        };
        Some(Self {
            occurred_at,
            inputs,
            outputs,
        })
    }
}

/// The part of a stack's life that belongs to the traced lineage, both ends inclusive.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct LineageWindow {
    /// The stack.
    pub item: InstanceId,
    /// Start, or `None` for its whole past.
    pub from: Option<DateTime<Utc>>,
    /// End, or `None` for its whole future.
    pub to: Option<DateTime<Utc>>,
}

/// Breadth-first search over [`LineageLink`]s that leaves loading them to the caller.
///
/// Alternate [`Self::take_frontier`] and [`Self::absorb`] until the frontier is empty.
#[derive(Debug, Clone)]
pub struct ItemLineage {
    root: InstanceId,
    ancestors: BTreeMap<InstanceId, DateTime<Utc>>,
    descendants: BTreeMap<InstanceId, DateTime<Utc>>,
    frontier: LineageFrontier,
    truncated: bool,
}

/// Stacks whose links have not been loaded yet.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct LineageFrontier {
    /// Links that produced these stacks inside the window are needed.
    pub produced: Vec<LineageWindow>,
    /// Links that used these stacks inside the window are needed.
    pub used: Vec<LineageWindow>,
}

impl LineageFrontier {
    /// Returns `true` when the search is complete.
    pub fn is_empty(&self) -> bool {
        self.produced.is_empty() && self.used.is_empty()
    }
}

impl ItemLineage {
    /// Starts at `root`, whose whole life is relevant.
    pub fn new(root: InstanceId) -> Self {
        let whole = LineageWindow {
            item: root,
            from: None,
            to: None,
        };
        Self {
            root,
            ancestors: BTreeMap::new(),
            descendants: BTreeMap::new(),
            frontier: LineageFrontier {
                produced: vec![whole],
                used: vec![whole],
            },
            truncated: false,
        }
    }

    /// Returns the stacks to load links for next.
    pub fn take_frontier(&mut self) -> LineageFrontier {
        std::mem::take(&mut self.frontier)
    }

    /// Records a link. Links that do not touch the lineage are ignored.
    pub fn absorb(&mut self, link: &LineageLink) {
        let at = link.occurred_at;
        let explains_past = link
            .outputs
            .iter()
            .any(|i| *i == self.root || self.ancestors.get(i).is_some_and(|t| at <= *t));
        let continues = link
            .inputs
            .iter()
            .any(|i| *i == self.root || self.descendants.get(i).is_some_and(|t| at >= *t));

        if explains_past {
            for &item in &link.inputs {
                let known = self.ancestors.get(&item).copied();
                if item != self.root && known.is_none_or(|t| t < at) && self.has_room_for(item) {
                    self.ancestors.insert(item, at);
                    self.frontier.produced.push(LineageWindow {
                        item,
                        from: None,
                        to: Some(at),
                    });
                }
            }
        }
        if continues {
            for &item in &link.outputs {
                let known = self.descendants.get(&item).copied();
                if item != self.root && known.is_none_or(|t| t > at) && self.has_room_for(item) {
                    self.descendants.insert(item, at);
                    self.frontier.used.push(LineageWindow {
                        item,
                        from: Some(at),
                        to: None,
                    });
                }
            }
        }
    }

    fn has_room_for(&mut self, item: InstanceId) -> bool {
        if self.ancestors.contains_key(&item)
            || self.descendants.contains_key(&item)
            || self.ancestors.len() + self.descendants.len() < MAX_LINEAGE_ITEMS
        {
            return true;
        }
        self.truncated = true;
        false
    }

    /// Marks the lineage as incomplete, for callers that stop loading links early.
    pub fn mark_truncated(&mut self) {
        self.truncated = true;
    }

    /// Returns `true` when parts of the lineage were left out.
    pub fn is_truncated(&self) -> bool {
        self.truncated
    }

    /// Returns which part of which stack's life belongs to the lineage. A stack appears twice
    /// when it is both an ancestor and a descendant.
    pub fn windows(&self) -> Vec<LineageWindow> {
        let root = LineageWindow {
            item: self.root,
            from: None,
            to: None,
        };
        let past = self.ancestors.iter().map(|(&item, &at)| LineageWindow {
            item,
            from: None,
            to: Some(at),
        });
        let future = self.descendants.iter().map(|(&item, &at)| LineageWindow {
            item,
            from: Some(at),
            to: None,
        });
        std::iter::once(root).chain(past).chain(future).collect()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use chrono::Duration;

    fn item(n: u64) -> InstanceId {
        InstanceId::deterministic(DateTime::UNIX_EPOCH, n)
    }

    fn at(secs: i64) -> DateTime<Utc> {
        DateTime::UNIX_EPOCH + Duration::seconds(secs)
    }

    fn trace(root: InstanceId, links: &[LineageLink]) -> ItemLineage {
        let mut lineage = ItemLineage::new(root);
        while !lineage.take_frontier().is_empty() {
            for link in links {
                lineage.absorb(link);
            }
        }
        lineage
    }

    fn link(secs: i64, inputs: &[u64], outputs: &[u64]) -> LineageLink {
        LineageLink {
            occurred_at: at(secs),
            inputs: inputs.iter().map(|n| item(*n)).collect(),
            outputs: outputs.iter().map(|n| item(*n)).collect(),
        }
    }

    #[test]
    fn siblings_and_what_happened_to_a_parent_afterwards_are_left_out() {
        // 1 -> 2 at t1, 1 -> 3 at t2, 9 -> 1 at t3 (too late to matter to 2), 2 + 4 -> 5 at t4.
        let links = [
            link(1, &[1], &[2]),
            link(2, &[1], &[3]),
            link(3, &[9], &[1]),
            link(4, &[2, 4], &[5]),
        ];
        let windows = trace(item(2), &links).windows();
        let ids: Vec<_> = windows.iter().map(|w| w.item).collect();
        assert_eq!(ids, [item(2), item(1), item(5)]);
        assert_eq!(windows[1].to, Some(at(1)));
        assert_eq!(windows[2].from, Some(at(4)));
    }

    #[test]
    fn a_stack_merged_back_into_its_parent_terminates_and_appears_on_both_sides() {
        let links = [link(1, &[1], &[2]), link(5, &[2], &[1])];
        let windows = trace(item(2), &links).windows();
        assert_eq!(windows.len(), 3);
        assert_eq!((windows[1].item, windows[1].to), (item(1), Some(at(1))));
        assert_eq!((windows[2].item, windows[2].from), (item(1), Some(at(5))));
    }

    #[test]
    fn an_oversized_lineage_is_cut_and_says_so() {
        let links: Vec<_> = (0..MAX_LINEAGE_ITEMS as u64 + 5)
            .map(|n| link(n as i64, &[0], &[n + 1]))
            .collect();
        let lineage = trace(item(0), &links);
        assert!(lineage.is_truncated());
        assert_eq!(lineage.windows().len(), MAX_LINEAGE_ITEMS + 1);
    }
}
