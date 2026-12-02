//! Linked entailment: a fact follows from visible facts of other types only along events that
//! the objects of the log connect.
//!
//! A path `a = x_0 -> ... -> x_k = c` of visible facts `(t_i, x_{i-1}, x_i)` of the kinds
//! [`Abstraction::steps`] lists entails `(ot, a, c)` when the participations carry every
//! `ot`-object along the path, as [`Composition`] defines per kind. The conditions read only which
//! objects an event involves, never timestamps, so the conclusion holds in every log with the
//! same participations in which the visible facts hold.

use rustc_hash::{FxHashMap as HashMap, FxHashSet as HashSet};
use std::cell::RefCell;

use super::abstraction::{Abstraction, Entailment, Fact, FactKind, Step};
use super::log::{Act, LogView, Ot};

/// How facts of one kind follow from visible facts.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum Composition {
    /// Only while the fact itself is visible.
    Visible,
    /// `(t, x, y)`: every `t`-object has all its `x`-events at or before all its `y`-events.
    /// Entailed along a path when every `a`-event and every `c`-event of each object are joined
    /// by a chain of events, consecutive ones sharing an object of the step's type.
    Before,
    /// `(t, x, y)`: for every `x`-event and every `t`-object it involves, a later `y`-event
    /// involves the object.
    Response,
    /// `(t, x, y)`: every `y`-event of a `t`-object is preceded by an `x`-event of the object.
    Precedence,
    /// `(t, x, y)`: for every `x`-event and every `t`-object it involves, a `y`-event at any time
    /// involves the object. Entailed as [`Composition::Response`], ignoring time.
    Coexistence,
}

/// Longest path of visible facts that entails a fact.
pub(crate) const MAX_PATH: usize = 4;
/// One event or object a link check reads, in the work units of the search.
pub(crate) const READ_COST: u64 = 1;
/// Most events one source reaches at one step of a path. A path that reaches more counts as not
/// linking, which can only keep more cells flowing.
pub(crate) const MAX_FRONTIER: usize = 1 << 15;

/// Every object's recorded events, sorted by activity and then by event.
pub(crate) struct ByActivity {
    off: Vec<usize>,
    evs: Vec<u32>,
}

impl ByActivity {
    pub(crate) fn build(view: &LogView) -> Self {
        let n = view.n_objects();
        let mut off = Vec::with_capacity(n + 1);
        let mut evs = Vec::new();
        off.push(0);
        for o in 0..n as u32 {
            let start = evs.len();
            evs.extend_from_slice(view.events(o));
            evs[start..].sort_unstable_by_key(|e| (view.ev_act[*e as usize], *e));
            off.push(evs.len());
        }
        ByActivity { off, evs }
    }
}

/// The participations Reflow reads: the recorded ones and the written ones of added cells.
pub(crate) struct Participations<'a> {
    view: &'a LogView,
    by_act: &'a ByActivity,
    extra_by_ev: HashMap<u32, Vec<u32>>,
    extra_by_ob: HashMap<u32, Vec<u32>>,
}

impl<'a> Participations<'a> {
    /// `written` are participations of unrecorded cells, so none of them is recorded.
    pub(crate) fn new(view: &'a LogView, by_act: &'a ByActivity, written: &[(u32, u32)]) -> Self {
        let mut extra_by_ev: HashMap<u32, Vec<u32>> = HashMap::default();
        let mut extra_by_ob: HashMap<u32, Vec<u32>> = HashMap::default();
        for (e, o) in written {
            extra_by_ev.entry(*e).or_default().push(*o);
            extra_by_ob.entry(*o).or_default().push(*e);
        }
        for v in extra_by_ev.values_mut().chain(extra_by_ob.values_mut()) {
            v.sort_unstable();
            v.dedup();
        }
        Participations {
            view,
            by_act,
            extra_by_ev,
            extra_by_ob,
        }
    }

    fn objects_of_type(&self, e: u32, t: Ot, mut f: impl FnMut(u32)) {
        let objs = self.view.objects(e);
        let ty = |o: &u32| self.view.ob_type[*o as usize];
        let lo = objs.partition_point(|o| ty(o) < t);
        let hi = objs.partition_point(|o| ty(o) <= t);
        objs[lo..hi].iter().for_each(|o| f(*o));
        if let Some(extra) = self.extra_by_ev.get(&e) {
            extra.iter().filter(|o| ty(o) == t).for_each(|o| f(*o));
        }
    }

    fn names(&self, e: u32, o: u32) -> bool {
        let objs = self.view.objects(e);
        let key = (self.view.ob_type[o as usize], o);
        objs.binary_search_by_key(&key, |x| (self.view.ob_type[*x as usize], *x))
            .is_ok()
            || self
                .extra_by_ev
                .get(&e)
                .is_some_and(|v| v.binary_search(&o).is_ok())
    }

    fn events_at(&self, o: u32, x: Act, mut f: impl FnMut(u32)) {
        let b = self.by_act;
        let evs = &b.evs[b.off[o as usize]..b.off[o as usize + 1]];
        let act = |e: &u32| self.view.ev_act[*e as usize];
        let lo = evs.partition_point(|e| act(e) < x);
        let hi = evs.partition_point(|e| act(e) <= x);
        evs[lo..hi].iter().for_each(|e| f(*e));
        if let Some(extra) = self.extra_by_ob.get(&o) {
            extra.iter().filter(|e| act(e) == x).for_each(|e| f(*e));
        }
    }

    fn has_event_at(&self, o: u32, x: Act) -> bool {
        let mut any = false;
        self.events_at(o, x, |_| any = true);
        any
    }

    /// The objects of type `ot` involved in some event of activity `x`.
    fn objects_at(&self, x: Act, ot: Ot) -> Vec<u32> {
        let mut out = Vec::new();
        for e in &self.view.evs_of_act[x] {
            self.objects_of_type(*e, ot, |o| out.push(o));
        }
        for (e, objs) in &self.extra_by_ev {
            if self.view.ev_act[*e as usize] == x {
                out.extend(
                    objs.iter()
                        .filter(|o| self.view.ob_type[**o as usize] == ot),
                );
            }
        }
        out.sort_unstable();
        out.dedup();
        out
    }
}

/// Outcome of checking a path, or a prefix of one, for a fact.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Check {
    /// The complete path entails the fact.
    Linked,
    /// The path does not entail the fact, but a longer one through it may.
    Open,
    /// No path through this prefix entails the fact.
    Dead,
}

/// A fact, a path by fact index, and whether the path is complete.
type CheckKey = (usize, Vec<usize>, bool);

/// The linked entailment over a fixed set of facts and participations.
pub(crate) struct Links<'a> {
    parts: Participations<'a>,
    facts: Vec<Fact>,
    rules: Vec<Composition>,
    /// Per kind of the facts, the kinds a path for it steps along.
    steps: HashMap<FactKind, Vec<Step>>,
    index: HashMap<Fact, usize>,
    /// Facts of a kind by their first activity, sorted.
    from: HashMap<(FactKind, Act), Vec<usize>>,
    /// Facts of a kind by their second activity, sorted.
    into: HashMap<(FactKind, Act), Vec<usize>>,
    memo: RefCell<HashMap<CheckKey, Check>>,
    /// Events and objects read since [`Links::take_work`] was last called.
    work: RefCell<u64>,
    /// Per fact, the last path that entailed it.
    witness: RefCell<HashMap<usize, Vec<usize>>>,
    /// Checks cut off at [`MAX_FRONTIER`].
    pub(crate) capped: RefCell<usize>,
}

impl<'a> Links<'a> {
    pub(crate) fn new(
        parts: Participations<'a>,
        facts: &[Fact],
        abstraction: &dyn Abstraction,
    ) -> Self {
        let mut index = HashMap::default();
        let mut steps = HashMap::default();
        let mut from: HashMap<(FactKind, Act), Vec<usize>> = HashMap::default();
        let mut into: HashMap<(FactKind, Act), Vec<usize>> = HashMap::default();
        for (i, f) in facts.iter().enumerate() {
            index.insert(*f, i);
            from.entry((f.kind, f.activities[0])).or_default().push(i);
            into.entry((f.kind, f.activities[1])).or_default().push(i);
            steps
                .entry(f.kind)
                .or_insert_with(|| abstraction.steps(f.kind));
        }
        Links {
            parts,
            rules: facts
                .iter()
                .map(|f| abstraction.composition(f.kind))
                .collect(),
            steps,
            facts: facts.to_vec(),
            index,
            from,
            into,
            memo: RefCell::new(HashMap::default()),
            work: RefCell::new(0),
            witness: RefCell::new(HashMap::default()),
            capped: RefCell::new(0),
        }
    }

    pub(crate) fn index_of(&self, f: &Fact) -> Option<usize> {
        self.index.get(f).copied()
    }

    /// The entailment of the facts marked in `visible`, by index into [`Links::facts`].
    pub(crate) fn entailment(&self, visible: Vec<bool>) -> LinkedEntailment<'_, 'a> {
        LinkedEntailment {
            links: self,
            visible,
        }
    }

    pub(crate) fn entailment_of(&self, visible: &[Fact]) -> LinkedEntailment<'_, 'a> {
        let mut mask = vec![false; self.facts.len()];
        for f in visible {
            if let Some(i) = self.index_of(f) {
                mask[i] = true;
            }
        }
        self.entailment(mask)
    }

    /// Work since the last call, in the work units of the search.
    pub(crate) fn take_work(&self) -> u64 {
        std::mem::take(&mut *self.work.borrow_mut()) * READ_COST
    }

    fn read(&self, n: usize) {
        *self.work.borrow_mut() += n as u64;
    }

    /// The facts that entail fact `g` along a one-step path, `g` first.
    pub(crate) fn one_step(&self, g: usize) -> Vec<usize> {
        let mut out = vec![g];
        let (start, end) = self.ends(g);
        if start == end || self.rules[g] == Composition::Visible {
            return out;
        }
        let backward = self.backward(g);
        for s in &self.steps[&self.facts[g].kind] {
            let back = backward != s.reversed;
            let (index, reached) = if back {
                (&self.into, 0)
            } else {
                (&self.from, 1)
            };
            for &h in index.get(&(s.kind, start)).map_or(&[][..], Vec::as_slice) {
                if h != g
                    && self.facts[h].activities[reached] == end
                    && self.check(g, &[h], true) == Check::Linked
                {
                    out.push(h);
                }
            }
        }
        out
    }

    /// Whether a path for fact `g` runs from its second activity to its first.
    fn backward(&self, g: usize) -> bool {
        self.rules[g] == Composition::Precedence
    }

    /// The activities a path for fact `g` starts and ends at.
    fn ends(&self, g: usize) -> (Act, Act) {
        let [a, c] = self.facts[g].activities;
        if self.backward(g) {
            (c, a)
        } else {
            (a, c)
        }
    }

    /// The activity step fact `h` reaches on a path for fact `g`.
    fn reached(&self, g: usize, h: usize) -> Act {
        let s = self.steps[&self.facts[g].kind]
            .iter()
            .find(|s| s.kind == self.facts[h].kind)
            .expect("a step kind of the fact");
        let back = self.backward(g) != s.reversed;
        self.facts[h].activities[if back { 0 } else { 1 }]
    }

    fn entails(&self, g: usize, visible: &[bool]) -> bool {
        if visible[g] {
            return true;
        }
        if self.rules[g] == Composition::Visible {
            return false;
        }
        let (start, end) = self.ends(g);
        if let Some(w) = self.witness.borrow().get(&g) {
            if w.iter().all(|h| visible[*h]) {
                return true;
            }
        }
        // Shortest paths first: most facts that follow at all follow along one or two steps.
        for limit in 1..=MAX_PATH {
            let mut path = Vec::new();
            let mut used = vec![start];
            if self.search(g, start, end, visible, &mut path, &mut used, limit) {
                self.witness.borrow_mut().insert(g, path);
                return true;
            }
        }
        false
    }

    #[allow(clippy::too_many_arguments)]
    fn search(
        &self,
        g: usize,
        at: Act,
        end: Act,
        visible: &[bool],
        path: &mut Vec<usize>,
        used: &mut Vec<Act>,
        limit: usize,
    ) -> bool {
        if path.len() == limit {
            return false;
        }
        let backward = self.backward(g);
        // Steps of several kinds with the same type and activity reached are checked alike.
        let mut tried: Vec<(Ot, Act)> = Vec::new();
        for s in &self.steps[&self.facts[g].kind] {
            let back = backward != s.reversed;
            let (index, reached) = if back {
                (&self.into, 0)
            } else {
                (&self.from, 1)
            };
            for &h in index.get(&(s.kind, at)).map_or(&[][..], Vec::as_slice) {
                let next = self.facts[h].activities[reached];
                let sig = (self.facts[h].object_type, next);
                if !visible[h] || used.contains(&next) || tried.contains(&sig) {
                    continue;
                }
                tried.push(sig);
                if self.step(g, h, next, end, visible, path, used, limit) {
                    return true;
                }
            }
        }
        false
    }

    /// [`Links::search`] past step fact `h`, which reaches `next`.
    #[allow(clippy::too_many_arguments)]
    fn step(
        &self,
        g: usize,
        h: usize,
        next: Act,
        end: Act,
        visible: &[bool],
        path: &mut Vec<usize>,
        used: &mut Vec<Act>,
        limit: usize,
    ) -> bool {
        path.push(h);
        // A shorter path is checked under its own, smaller limit.
        let at_limit = path.len() == limit;
        let found = if at_limit {
            next == end && self.check(g, path, true) == Check::Linked
        } else {
            next != end && self.check(g, path, false) != Check::Dead && {
                used.push(next);
                let r = self.search(g, next, end, visible, path, used, limit);
                used.pop();
                r
            }
        };
        if !found {
            path.pop();
        }
        found
    }

    /// Check `path`, facts in the order of evaluation, for fact `g`, memoized.
    fn check(&self, g: usize, path: &[usize], complete: bool) -> Check {
        let key = (g, path.to_vec(), complete);
        if let Some(c) = self.memo.borrow().get(&key) {
            return *c;
        }
        let c = self.evaluate(g, path, complete);
        self.memo.borrow_mut().insert(key, c);
        c
    }

    fn evaluate(&self, g: usize, path: &[usize], complete: bool) -> Check {
        let ot = self.facts[g].object_type;
        // Steps as (type of the shared object, activity reached).
        let steps: Vec<(Ot, Act)> = path
            .iter()
            .map(|h| (self.facts[*h].object_type, self.reached(g, *h)))
            .collect();
        let (start, end) = self.ends(g);
        match self.rules[g] {
            Composition::Visible => Check::Dead,
            Composition::Before => self.chain(ot, start, end, &steps, complete),
            // A prefix check costs as much as a complete one and seldom prunes.
            Composition::Response | Composition::Precedence | Composition::Coexistence
                if !complete =>
            {
                Check::Open
            }
            Composition::Response | Composition::Precedence | Composition::Coexistence => {
                self.game(ot, start, end, &steps, complete)
            }
        }
    }

    /// [`Composition::Before`]: from every `start`-event, the events reached along `steps`
    /// include every `end`-event of each `ot`-object the start event involves.
    fn chain(&self, ot: Ot, start: Act, end: Act, steps: &[(Ot, Act)], complete: bool) -> Check {
        let p = &self.parts;
        let mut open = false;
        for e0 in &p.view.evs_of_act[start] {
            let mut sources = Vec::new();
            p.objects_of_type(*e0, ot, |o| {
                if p.has_event_at(o, end) {
                    sources.push(o)
                }
            });
            if sources.is_empty() {
                continue;
            }
            let Some(reached) = self.frontier(&[*e0], steps) else {
                *self.capped.borrow_mut() += 1;
                return Check::Dead;
            };
            if reached.is_empty() {
                return Check::Dead;
            }
            if !complete {
                continue;
            }
            let reached: HashSet<u32> = reached.into_iter().collect();
            let mut all = true;
            for o in sources {
                p.events_at(o, end, |e| all &= reached.contains(&e));
            }
            if !all {
                open = true;
            }
        }
        if complete && !open {
            Check::Linked
        } else {
            Check::Open
        }
    }

    /// The events reached from `from` along `steps`, or `None` past [`MAX_FRONTIER`].
    fn frontier(&self, from: &[u32], steps: &[(Ot, Act)]) -> Option<Vec<u32>> {
        let p = &self.parts;
        let mut events: Vec<u32> = from.to_vec();
        for (t, x) in steps {
            let mut objs: Vec<u32> = Vec::new();
            for e in &events {
                p.objects_of_type(*e, *t, |o| objs.push(o));
            }
            objs.sort_unstable();
            objs.dedup();
            let mut next: Vec<u32> = Vec::new();
            for o in &objs {
                p.events_at(*o, *x, |e| next.push(e));
                if next.len() > MAX_FRONTIER {
                    return None;
                }
            }
            self.read(events.len() + objs.len() + next.len());
            next.sort_unstable();
            next.dedup();
            if next.is_empty() {
                return Some(next);
            }
            events = next;
        }
        Some(events)
    }

    /// [`Composition::Response`], [`Composition::Coexistence`], and [`Composition::Precedence`]
    /// on the reversed path: every `start`-event of every `ot`-object `o` involves a good step-1
    /// object. An object of step `i` is good if it has events at the activity of step `i` and each
    /// involves a good object of step `i + 1`. An object of the last step is good if it has
    /// `end`-events and each involves `o`. Requiring the events to exist keeps a fact the log
    /// violates for some object from carrying the conclusion.
    fn game(&self, ot: Ot, start: Act, end: Act, steps: &[(Ot, Act)], complete: bool) -> Check {
        let p = &self.parts;
        let k = steps.len();
        let mut open = false;
        for o in p.objects_at(start, ot) {
            let mut e0: Vec<u32> = Vec::new();
            p.events_at(o, start, |e| e0.push(e));
            // Layers: events[0] the start events, objects[i] and events[i + 1] reached by step i.
            let mut events: Vec<Vec<u32>> = vec![e0];
            let mut objects: Vec<Vec<u32>> = Vec::with_capacity(k);
            for (t, x) in steps {
                let mut objs: Vec<u32> = Vec::new();
                for e in events.last().expect("start layer") {
                    p.objects_of_type(*e, *t, |r| objs.push(r));
                }
                objs.sort_unstable();
                objs.dedup();
                let mut next: Vec<u32> = Vec::new();
                for r in &objs {
                    p.events_at(*r, *x, |e| next.push(e));
                    if next.len() > MAX_FRONTIER {
                        *self.capped.borrow_mut() += 1;
                        return Check::Dead;
                    }
                }
                self.read(objs.len() + next.len());
                next.sort_unstable();
                next.dedup();
                if objs.is_empty() {
                    return Check::Dead;
                }
                objects.push(objs);
                events.push(next);
            }
            if !complete {
                continue;
            }
            // Backward: good objects of the last step, then good events and objects before.
            let mut good: HashSet<u32> = objects[k - 1]
                .iter()
                .copied()
                .filter(|r| {
                    let (mut all, mut any) = (true, false);
                    p.events_at(*r, end, |e| {
                        any = true;
                        all &= p.names(e, o);
                    });
                    any && all
                })
                .collect();
            for i in (0..k).rev() {
                let (t, _) = steps[i];
                let good_events: HashSet<u32> = events[i]
                    .iter()
                    .copied()
                    .filter(|e| {
                        let mut any = false;
                        p.objects_of_type(*e, t, |r| any |= good.contains(&r));
                        any
                    })
                    .collect();
                if i == 0 {
                    if !events[0].iter().all(|e| good_events.contains(e)) {
                        open = true;
                    }
                    break;
                }
                let (_, x_prev) = steps[i - 1];
                good = objects[i - 1]
                    .iter()
                    .copied()
                    .filter(|r| {
                        let (mut all, mut any) = (true, false);
                        p.events_at(*r, x_prev, |e| {
                            any = true;
                            all &= good_events.contains(&e);
                        });
                        any && all
                    })
                    .collect();
            }
            if open {
                break;
            }
        }
        if complete && !open {
            Check::Linked
        } else {
            Check::Open
        }
    }
}

/// [`Links`] with a set of visible facts.
pub(crate) struct LinkedEntailment<'l, 'a> {
    links: &'l Links<'a>,
    visible: Vec<bool>,
}

impl Entailment for LinkedEntailment<'_, '_> {
    fn entails(&self, fact: &Fact) -> bool {
        self.links
            .index_of(fact)
            .is_some_and(|g| self.links.entails(g, &self.visible))
    }
}

/// OC-DECLARE kinds, `<arc type>-<label>`, and the orderings. `EP` facts list the earlier
/// activity first.
#[cfg(test)]
pub(crate) mod kinds {
    use super::*;
    use crate::analysis::object_centric::reflow::abstraction::AbstractionInput;

    pub(crate) const ORD: FactKind = FactKind::ORDER;
    pub(crate) const EF_EACH: FactKind = FactKind("EF-each");
    pub(crate) const EF_ALL: FactKind = FactKind("EF-all");
    pub(crate) const EF_ANY: FactKind = FactKind("EF-any");
    pub(crate) const EP_EACH: FactKind = FactKind("EP-each");
    pub(crate) const EP_ALL: FactKind = FactKind("EP-all");
    pub(crate) const EP_ANY: FactKind = FactKind("EP-any");
    pub(crate) const AS_EACH: FactKind = FactKind("AS-each");
    pub(crate) const AS_ALL: FactKind = FactKind("AS-all");
    pub(crate) const AS_ANY: FactKind = FactKind("AS-any");
    pub(crate) const ALL: [FactKind; 10] = [
        ORD, EF_EACH, EF_ALL, EF_ANY, EP_EACH, EP_ALL, EP_ANY, AS_EACH, AS_ALL, AS_ANY,
    ];

    /// The rules of the kinds above, with no facts of its own.
    pub(crate) struct Rules;

    impl Abstraction for Rules {
        fn facts(&self, _input: &AbstractionInput<'_>) -> Vec<Fact> {
            Vec::new()
        }

        fn composition(&self, kind: FactKind) -> Composition {
            match kind {
                ORD => Composition::Before,
                EF_EACH => Composition::Response,
                EP_EACH => Composition::Precedence,
                AS_EACH => Composition::Coexistence,
                _ => Composition::Visible,
            }
        }

        fn steps(&self, kind: FactKind) -> Vec<Step> {
            let step = |kind, reversed| Step { kind, reversed };
            match kind {
                EF_EACH => vec![step(EF_EACH, false), step(EF_ALL, false)],
                EP_EACH => vec![step(EP_EACH, false), step(EP_ALL, false)],
                AS_EACH => vec![
                    step(AS_EACH, false),
                    step(AS_ALL, false),
                    step(EF_EACH, false),
                    step(EF_ALL, false),
                    step(EP_EACH, true),
                    step(EP_ALL, true),
                ],
                _ => vec![step(kind, false)],
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::kinds::*;
    use super::*;
    use crate::core::chrono::DateTime;
    use crate::core::event_data::object_centric::linked_ocel::SlimLinkedOCEL;

    /// An event: activity, time in seconds, and `(type, object)` participations.
    type Ev<'s> = (&'s str, i64, &'s [(&'s str, &'s str)]);

    fn log(events: &[Ev<'_>]) -> SlimLinkedOCEL {
        let mut ocel = SlimLinkedOCEL::new();
        let mut types: Vec<&str> = events
            .iter()
            .flat_map(|e| e.2.iter().map(|o| o.0))
            .collect();
        types.sort();
        types.dedup();
        for t in &types {
            ocel.add_object_type(t, Vec::new());
        }
        let mut acts: Vec<&str> = events.iter().map(|e| e.0).collect();
        acts.sort();
        acts.dedup();
        for a in &acts {
            ocel.add_event_type(a, Vec::new());
        }
        let mut ids = HashMap::default();
        for (_, _, objs) in events {
            for (t, o) in *objs {
                ids.entry(*o).or_insert_with(|| {
                    ocel.add_object(t, Some(o.to_string()), Vec::new(), Vec::new())
                        .unwrap()
                });
            }
        }
        for (n, (a, ms, objs)) in events.iter().enumerate() {
            let at = DateTime::from_timestamp_millis(1_600_000_000_000 + ms * 1000)
                .unwrap()
                .fixed_offset();
            let rel = objs
                .iter()
                .map(|(_, o)| ("q".to_string(), ids[o]))
                .collect();
            ocel.add_event(a, at, Some(format!("e{n}")), Vec::new(), rel);
        }
        ocel
    }

    /// Whether `visible` entails `target`, facts as `(kind, type, a, b)` by name.
    fn entails(
        events: &[Ev<'_>],
        visible: &[(FactKind, &str, &str, &str)],
        target: (FactKind, &str, &str, &str),
    ) -> bool {
        let ocel = log(events);
        let view = LogView::new(&ocel);
        let by_act = ByActivity::build(&view);
        let fact = |(k, t, a, b): (FactKind, &str, &str, &str)| Fact {
            kind: k,
            object_type: view.types.iter().position(|x| x == t).unwrap(),
            activities: [a, b].map(|x| view.activities.iter().position(|y| y == x).unwrap()),
        };
        let vis: Vec<Fact> = visible.iter().map(|v| fact(*v)).collect();
        let mut facts = vis.clone();
        facts.push(fact(target));
        let links = Links::new(Participations::new(&view, &by_act, &[]), &facts, &Rules);
        links.entailment_of(&vis).entails(&fact(target))
    }

    const RESP: FactKind = EF_EACH;
    const PREC: FactKind = EP_EACH;

    #[test]
    fn a_path_through_unrelated_objects_entails_nothing() {
        let events: &[Ev<'_>] = &[
            ("a", 3, &[("items", "i"), ("orders", "o")]),
            ("b", 4, &[("orders", "o")]),
            ("b", 0, &[("packages", "p")]),
            ("c", 1, &[("items", "i"), ("packages", "p")]),
        ];
        let vis = [(ORD, "orders", "a", "b"), (ORD, "packages", "b", "c")];
        assert!(!entails(events, &vis, (ORD, "items", "a", "c")));
    }

    #[test]
    fn a_path_through_a_shared_event_entails_the_ordering() {
        let events: &[Ev<'_>] = &[
            ("pick", 1, &[("items", "i")]),
            ("create", 2, &[("items", "i"), ("packages", "p")]),
            ("ship", 3, &[("items", "i"), ("packages", "p")]),
        ];
        let vis = [
            (ORD, "items", "pick", "create"),
            (ORD, "packages", "create", "ship"),
        ];
        assert!(entails(events, &vis, (ORD, "items", "pick", "ship")));
    }

    #[test]
    fn a_middle_activity_an_object_skips_breaks_the_chain() {
        let events: &[Ev<'_>] = &[
            ("a", 1, &[("T", "o1")]),
            ("b", 2, &[("T", "o1")]),
            ("b", 1, &[("T", "o2")]),
            ("c", 2, &[("T", "o2")]),
            ("c", 1, &[("T", "o3")]),
            ("a", 2, &[("T", "o3")]),
        ];
        let vis = [(ORD, "T", "a", "b"), (ORD, "T", "b", "c")];
        assert!(!entails(events, &vis, (ORD, "T", "a", "c")));
    }

    #[test]
    fn another_type_stands_in_only_where_it_names_the_objects() {
        let unlinked: &[Ev<'_>] = &[
            ("a", 1, &[("items", "i"), ("orders", "o")]),
            ("c", 2, &[("items", "i")]),
            ("c", 3, &[("orders", "o")]),
        ];
        let vis = [(ORD, "orders", "a", "c")];
        assert!(!entails(unlinked, &vis, (ORD, "items", "a", "c")));
        let linked: &[Ev<'_>] = &[
            ("a", 1, &[("items", "i"), ("orders", "o")]),
            ("c", 2, &[("items", "i"), ("orders", "o")]),
        ];
        assert!(entails(linked, &vis, (ORD, "items", "a", "c")));
    }

    /// Placing involves the order and both items, each pick the order and one item.
    #[test]
    fn a_coarse_type_follows_through_the_objects_it_shares_per_event() {
        let events: &[Ev<'_>] = &[
            (
                "place",
                1,
                &[("orders", "o"), ("items", "i1"), ("items", "i2")],
            ),
            ("pick", 2, &[("orders", "o"), ("items", "i1")]),
            ("pick", 3, &[("orders", "o"), ("items", "i2")]),
        ];
        let vis = [(ORD, "items", "place", "pick")];
        assert!(entails(events, &vis, (ORD, "orders", "place", "pick")));
    }

    #[test]
    fn precedence_does_not_entail_response() {
        let events: &[Ev<'_>] = &[
            ("a", 1, &[("T", "o1")]),
            ("a", 2, &[("T", "o2")]),
            ("b", 3, &[("T", "o2")]),
        ];
        assert!(!entails(
            events,
            &[(PREC, "T", "a", "b")],
            (RESP, "T", "a", "b")
        ));
    }

    /// The order's second `b` event involves no package, so following the order from `a` may
    /// end at an event that leads nowhere.
    #[test]
    fn a_response_needs_every_event_it_may_reach_to_continue() {
        let mut events: Vec<Ev<'_>> = vec![
            ("a", 5, &[("items", "i"), ("orders", "o")]),
            ("c", 2, &[("items", "i"), ("packages", "p")]),
            ("b", 1, &[("orders", "o"), ("packages", "p")]),
            ("b", 6, &[("orders", "o")]),
        ];
        let vis = [(RESP, "orders", "a", "b"), (RESP, "packages", "b", "c")];
        let target = (RESP, "items", "a", "c");
        assert!(!entails(&events, &vis, target));
        events.pop();
        assert!(entails(&events, &vis, target));
    }

    #[test]
    fn precedence_runs_the_path_backwards() {
        let events: &[Ev<'_>] = &[
            ("a", 1, &[("items", "i"), ("orders", "o")]),
            ("b", 2, &[("orders", "o"), ("packages", "p")]),
            ("c", 3, &[("items", "i"), ("packages", "p")]),
        ];
        let vis = [(PREC, "orders", "a", "b"), (PREC, "packages", "b", "c")];
        assert!(entails(events, &vis, (PREC, "items", "a", "c")));
        let other: &[Ev<'_>] = &[
            ("a", 1, &[("items", "i"), ("orders", "o")]),
            ("b", 2, &[("orders", "o"), ("packages", "p")]),
            ("b", 0, &[("orders", "o2"), ("packages", "p")]),
            ("c", 3, &[("items", "i"), ("packages", "p")]),
        ];
        assert!(!entails(other, &vis, (PREC, "items", "a", "c")));
    }

    /// `a` involves an item and its order, `b` the order and its package, `c` the package and
    /// the item.
    const RELAY: &[Ev<'static>] = &[
        ("a", 1, &[("items", "i"), ("orders", "o")]),
        ("b", 2, &[("orders", "o"), ("packages", "p")]),
        ("c", 3, &[("items", "i"), ("packages", "p")]),
    ];

    #[test]
    fn an_all_step_carries_an_each_fact() {
        let vis = [
            (EF_EACH, "orders", "a", "b"),
            (EF_ALL, "packages", "b", "c"),
        ];
        assert!(entails(RELAY, &vis, (EF_EACH, "items", "a", "c")));
        let vis = [
            (EP_ALL, "orders", "a", "b"),
            (EP_EACH, "packages", "b", "c"),
        ];
        assert!(entails(RELAY, &vis, (EP_EACH, "items", "a", "c")));
    }

    #[test]
    fn all_and_any_facts_are_never_chained() {
        let any = [(EF_ANY, "orders", "a", "b"), (EF_ANY, "packages", "b", "c")];
        assert!(!entails(RELAY, &any, (EF_EACH, "items", "a", "c")));
        assert!(!entails(RELAY, &any, (EF_ANY, "items", "a", "c")));
        let each = [
            (EF_EACH, "orders", "a", "b"),
            (EF_EACH, "packages", "b", "c"),
        ];
        assert!(!entails(RELAY, &each, (EF_ANY, "items", "a", "c")));
        let all = [(EF_ALL, "orders", "a", "b"), (EF_ALL, "packages", "b", "c")];
        assert!(!entails(RELAY, &all, (EF_ALL, "items", "a", "c")));
        let one = [(AS_ALL, "orders", "a", "c")];
        let linked: &[Ev<'_>] = &[
            ("a", 1, &[("items", "i"), ("orders", "o")]),
            ("c", 2, &[("items", "i"), ("orders", "o")]),
        ];
        assert!(entails(linked, &one, (AS_EACH, "items", "a", "c")));
        assert!(!entails(linked, &one, (AS_ALL, "items", "a", "c")));
    }

    #[test]
    fn a_coexistence_chains_across_types_and_kinds() {
        let vis = [
            (AS_EACH, "orders", "a", "b"),
            (AS_ALL, "packages", "b", "c"),
        ];
        assert!(entails(RELAY, &vis, (AS_EACH, "items", "a", "c")));
        let vis = [
            (EF_EACH, "orders", "a", "b"),
            (EF_ALL, "packages", "b", "c"),
        ];
        assert!(entails(RELAY, &vis, (AS_EACH, "items", "a", "c")));
        // The package's `c` precedes its `b`: a precedence from `c` to `b` steps from `b` to `c`.
        let vis = [
            (AS_EACH, "orders", "a", "b"),
            (EP_EACH, "packages", "c", "b"),
        ];
        assert!(entails(RELAY, &vis, (AS_EACH, "items", "a", "c")));
        let unlinked: &[Ev<'_>] = &[
            ("a", 1, &[("items", "i"), ("orders", "o")]),
            ("b", 2, &[("orders", "o"), ("packages", "p")]),
            ("c", 3, &[("items", "i")]),
            ("c", 4, &[("packages", "p")]),
        ];
        let vis = [
            (AS_EACH, "orders", "a", "b"),
            (AS_EACH, "packages", "b", "c"),
        ];
        assert!(!entails(unlinked, &vis, (AS_EACH, "items", "a", "c")));
    }

    /// A step forward in time and one backward compose to a coexistence, never to a response or a
    /// precedence; a coexistence never stands in for either.
    #[test]
    fn a_coexistence_path_ignores_time_and_entails_nothing_timed() {
        let mixed = [
            (EF_EACH, "orders", "a", "b"),
            (EP_EACH, "packages", "c", "b"),
        ];
        assert!(entails(RELAY, &mixed, (AS_EACH, "items", "a", "c")));
        assert!(!entails(RELAY, &mixed, (EF_EACH, "items", "a", "c")));
        assert!(!entails(RELAY, &mixed, (EP_EACH, "items", "a", "c")));
        let anytime = [
            (AS_EACH, "orders", "a", "b"),
            (AS_EACH, "packages", "b", "c"),
        ];
        assert!(!entails(RELAY, &anytime, (EF_EACH, "items", "a", "c")));
        assert!(!entails(RELAY, &anytime, (EP_EACH, "items", "a", "c")));
        let reversed = [
            (EP_EACH, "orders", "b", "a"),
            (EP_EACH, "packages", "c", "b"),
        ];
        assert!(!entails(RELAY, &reversed, (EF_EACH, "items", "a", "c")));
        assert!(entails(RELAY, &reversed, (AS_EACH, "items", "a", "c")));
    }
}

/// On random small logs with some written participations and random timestamps, every fact
/// entailed by true visible facts is true. All kinds share one entailment, so paths mix kinds.
#[cfg(test)]
mod falsify {
    use super::kinds::{self, ORD};
    use super::*;
    use crate::core::chrono::DateTime;
    use crate::core::event_data::object_centric::linked_ocel::SlimLinkedOCEL;

    struct Rng(u64);

    impl Rng {
        fn below(&mut self, n: u64) -> u64 {
            self.0 ^= self.0 << 13;
            self.0 ^= self.0 >> 7;
            self.0 ^= self.0 << 17;
            self.0 % n
        }
    }

    const TYPES: [&str; 3] = ["s", "t", "u"];
    const ACTS: [&str; 5] = ["a", "b", "c", "d", "e"];
    const RETIMES: usize = 8;
    /// Debug builds run about 15 times slower.
    const LOGS: usize = if cfg!(debug_assertions) { 200 } else { 1_500 };

    /// Per event: activity, and objects as `(type, index)` with whether they are written.
    type Events = Vec<(usize, Vec<((usize, usize), bool)>)>;

    fn random_events(rng: &mut Rng) -> Events {
        let n = 4 + rng.below(7) as usize;
        (0..n)
            .map(|_| {
                let k = 1 + rng.below(3) as usize;
                let mut objs: Vec<(usize, usize)> = (0..k)
                    .map(|_| (rng.below(3) as usize, rng.below(3) as usize))
                    .collect();
                objs.sort_unstable();
                objs.dedup();
                let act = rng.below(ACTS.len() as u64) as usize;
                (
                    act,
                    objs.into_iter().map(|o| (o, rng.below(4) == 0)).collect(),
                )
            })
            .collect()
    }

    /// The log with the recorded participations, and the written ones by index.
    fn build(events: &Events) -> (SlimLinkedOCEL, Vec<(u32, u32)>) {
        let mut ocel = SlimLinkedOCEL::new();
        for t in TYPES {
            ocel.add_object_type(t, Vec::new());
        }
        for a in ACTS {
            ocel.add_event_type(a, Vec::new());
        }
        let mut ids = HashMap::default();
        for (t, name) in TYPES.iter().enumerate() {
            for o in 0..3 {
                let id = ocel
                    .add_object(name, Some(format!("{t}-{o}")), Vec::new(), Vec::new())
                    .unwrap();
                ids.insert((t, o), id);
            }
        }
        let mut written = Vec::new();
        for (n, (a, objs)) in events.iter().enumerate() {
            let rel = objs
                .iter()
                .filter(|(_, w)| !w)
                .map(|(o, _)| ("q".to_string(), ids[o]))
                .collect();
            let at = DateTime::from_timestamp_millis(1_600_000_000_000)
                .unwrap()
                .fixed_offset();
            ocel.add_event(ACTS[*a], at, Some(format!("e{n}")), Vec::new(), rel);
            for (o, w) in objs {
                if *w {
                    written.push((n as u32, ids[o].into_inner()));
                }
            }
        }
        (ocel, written)
    }

    fn named(events: &Events, e: usize, o: (usize, usize)) -> bool {
        events[e].1.iter().any(|(x, _)| *x == o)
    }

    /// Whether `(t, x, y)` of `kind` holds under `time`, and whether it constrains anything.
    ///
    /// An OC-DECLARE fact constrains every source event that involves an object of `t`. Sources
    /// are `x`-events for `EF` and `AS` facts and `y`-events for `EP` facts.
    fn holds(
        events: &Events,
        time: &[i64],
        kind: FactKind,
        t: usize,
        x: usize,
        y: usize,
    ) -> (bool, bool) {
        let n = events.len();
        let at = |e: usize, a: usize| events[e].0 == a;
        if kind == ORD {
            let mut ok = true;
            let mut used = false;
            for o in (0..3).map(|o| (t, o)) {
                for e in (0..n).filter(|e| at(*e, x) && named(events, *e, o)) {
                    for f in (0..n).filter(|f| at(*f, y) && named(events, *f, o)) {
                        used = true;
                        ok &= time[e] <= time[f];
                    }
                }
            }
            return (ok, used);
        }
        let (arc, label) = kind.0.split_once('-').unwrap();
        let (src, dst) = if arc == "EP" { (y, x) } else { (x, y) };
        let timed = |e: usize, f: usize| match arc {
            "EF" => time[f] > time[e],
            "EP" => time[f] < time[e],
            _ => true,
        };
        let mut ok = true;
        let mut used = false;
        for e in (0..n).filter(|e| at(*e, src)) {
            let objs: Vec<(usize, usize)> = events[e]
                .1
                .iter()
                .map(|(o, _)| *o)
                .filter(|o| o.0 == t)
                .collect();
            if objs.is_empty() {
                continue;
            }
            used = true;
            let target = |f: usize| at(f, dst) && timed(e, f);
            ok &= match label {
                "each" => objs
                    .iter()
                    .all(|o| (0..n).any(|f| target(f) && named(events, f, *o))),
                "all" => (0..n).any(|f| target(f) && objs.iter().all(|o| named(events, f, *o))),
                _ => (0..n).any(|f| target(f) && objs.iter().any(|o| named(events, f, *o))),
            };
        }
        (ok, used)
    }

    #[test]
    fn no_random_log_falsifies_an_entailment() {
        let mut rng = Rng(0x9e37_79b9_7f4a_7c15);
        let mut facts = Vec::new();
        let mut spec = Vec::new();
        // Non-vacuous entailments per rule, total and multi-step, so the test cannot pass empty.
        let mut found: HashMap<Composition, (usize, usize)> = HashMap::default();
        let (mut via_all, mut via_other, mut via_reversed, mut mixed) = (0, 0, 0, 0);
        for _ in 0..LOGS {
            let events = random_events(&mut rng);
            let (ocel, written) = build(&events);
            let view = LogView::new(&ocel);
            let by_act = ByActivity::build(&view);
            if facts.is_empty() {
                for kind in kinds::ALL {
                    for (t, name) in TYPES.iter().enumerate() {
                        for x in 0..ACTS.len() {
                            for y in (0..ACTS.len()).filter(|y| *y != x) {
                                facts.push(Fact {
                                    kind,
                                    object_type: view.types.iter().position(|n| n == name).unwrap(),
                                    activities: [x, y].map(|i| {
                                        view.activities.iter().position(|n| n == ACTS[i]).unwrap()
                                    }),
                                });
                                spec.push((kind, t, x, y));
                            }
                        }
                    }
                }
            }
            let links = Links::new(
                Participations::new(&view, &by_act, &written),
                &facts,
                &kinds::Rules,
            );
            for _ in 0..RETIMES {
                let time: Vec<i64> = events.iter().map(|_| rng.below(6) as i64).collect();
                let truth: Vec<(bool, bool)> = spec
                    .iter()
                    .map(|(k, t, x, y)| holds(&events, &time, *k, *t, *x, *y))
                    .collect();
                // Hiding true facts at random lets weaker facts stand in for stronger ones.
                let keep: Vec<bool> = facts.iter().map(|_| rng.below(4) != 0).collect();
                // Hiding every fact about the pair of `g` leaves only paths of several steps.
                for (g, hide_pair) in (0..facts.len()).flat_map(|g| [(g, false), (g, true)]) {
                    let pair = |h: usize| {
                        let [a, c] = facts[h].activities;
                        let [x, y] = facts[g].activities;
                        (a, c) == (x, y) || (a, c) == (y, x)
                    };
                    let visible: Vec<bool> = (0..facts.len())
                        .map(|h| truth[h].0 && keep[h] && h != g && !(hide_pair && pair(h)))
                        .collect();
                    if !links.entails(g, &visible) {
                        continue;
                    }
                    let rule = links.rules[g];
                    assert_ne!(rule, Composition::Visible, "{:?} entailed", spec[g]);
                    assert!(
                        truth[g].0,
                        "{:?} entailed but false in {events:?} at {time:?}, path {:?}",
                        spec[g],
                        links
                            .witness
                            .borrow()
                            .get(&g)
                            .map(|w| w.iter().map(|h| spec[*h]).collect::<Vec<_>>())
                    );
                    if !truth[g].1 {
                        continue;
                    }
                    let n = found.entry(rule).or_default();
                    n.0 += 1;
                    let witness = links.witness.borrow();
                    let Some(w) = witness.get(&g) else { continue };
                    if w.len() < 2 {
                        continue;
                    }
                    n.1 += 1;
                    let kind = facts[g].kind;
                    let step_kinds: Vec<FactKind> = w.iter().map(|h| facts[*h].kind).collect();
                    via_all += step_kinds.iter().any(|k| k.0.ends_with("all")) as usize;
                    via_other += step_kinds.iter().any(|k| k.0[..2] != kind.0[..2]) as usize;
                    via_reversed += (kind == kinds::AS_EACH
                        && step_kinds.iter().any(|k| k.0.starts_with("EP")))
                        as usize;
                    mixed += step_kinds.iter().any(|k| *k != step_kinds[0]) as usize;
                }
            }
        }
        eprintln!(
            "{found:?}; all {via_all}, other kind {via_other}, reversed {via_reversed}, mixed {mixed}"
        );
        for rule in [
            Composition::Before,
            Composition::Response,
            Composition::Precedence,
            Composition::Coexistence,
        ] {
            let (n, multi) = found.get(&rule).copied().unwrap_or_default();
            assert!(
                n > 500 && multi > 100,
                "{rule:?}: {n} non-vacuous, {multi} multi-step"
            );
        }
        assert!(
            via_all > 100 && via_other > 100 && via_reversed > 100 && mixed > 100,
            "all {via_all}, other kind {via_other}, reversed {via_reversed}, mixed {mixed}"
        );
    }
}
