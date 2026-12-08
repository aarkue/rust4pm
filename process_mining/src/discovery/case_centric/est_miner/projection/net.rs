//! A labeled Petri net that can be edited: places and transitions are added and removed while
//! imprecise places are replaced by subnets
//!
//! Arcs have weight one. Transitions are labeled with activity ids of the mining run, or silent.
//! Removed places and transitions stay as dead entries, so ids are stable.

use std::collections::{BTreeSet, HashMap, HashSet};

use crate::core::{
    process_models::case_centric::petri_net::{ArcType, Marking},
    AcceptingPetriNet, PetriNet,
};

use super::super::DiscoveredPlace;
use crate::core::event_data::case_centric::utils::activity_projection::{
    END_ACTIVITY, START_ACTIVITY,
};

/// An editable labeled Petri net with one-token initial and final markings
#[derive(Debug, Clone)]
pub(crate) struct Net {
    /// Per transition: its activity, `None` if silent
    pub(crate) label: Vec<Option<usize>>,
    /// Per transition: its input places
    pub(crate) pre: Vec<BTreeSet<usize>>,
    /// Per transition: its output places
    pub(crate) post: Vec<BTreeSet<usize>>,
    t_alive: Vec<bool>,
    p_alive: Vec<bool>,
    /// Places marked with one token initially
    pub(crate) initial: BTreeSet<usize>,
    /// Places marked with one token at the end
    pub(crate) fin: BTreeSet<usize>,
    /// The silent start and end transitions of a net from the eST-Miner
    pub(crate) start: usize,
    pub(crate) end: usize,
}

impl Net {
    fn empty() -> Self {
        Net {
            label: Vec::new(),
            pre: Vec::new(),
            post: Vec::new(),
            t_alive: Vec::new(),
            p_alive: Vec::new(),
            initial: BTreeSet::new(),
            fin: BTreeSet::new(),
            start: 0,
            end: 0,
        }
    }

    pub(crate) fn add_place(&mut self) -> usize {
        self.p_alive.push(true);
        self.p_alive.len() - 1
    }

    pub(crate) fn add_transition(&mut self, label: Option<usize>) -> usize {
        self.label.push(label);
        self.pre.push(BTreeSet::new());
        self.post.push(BTreeSet::new());
        self.t_alive.push(true);
        self.label.len() - 1
    }

    pub(crate) fn remove_place(&mut self, p: usize) {
        self.p_alive[p] = false;
        for t in 0..self.label.len() {
            self.pre[t].remove(&p);
            self.post[t].remove(&p);
        }
        self.initial.remove(&p);
        self.fin.remove(&p);
    }

    /// Bring back a removed place with its arcs
    pub(crate) fn revive_place(
        &mut self,
        p: usize,
        producers: &BTreeSet<usize>,
        consumers: &BTreeSet<usize>,
    ) {
        self.p_alive[p] = true;
        for &t in producers {
            self.post[t].insert(p);
        }
        for &t in consumers {
            self.pre[t].insert(p);
        }
    }

    pub(crate) fn remove_transition(&mut self, t: usize) {
        self.t_alive[t] = false;
        self.pre[t].clear();
        self.post[t].clear();
    }

    pub(crate) fn places(&self) -> impl Iterator<Item = usize> + '_ {
        (0..self.p_alive.len()).filter(|&p| self.p_alive[p])
    }

    pub(crate) fn transitions(&self) -> impl Iterator<Item = usize> + '_ {
        (0..self.label.len()).filter(|&t| self.t_alive[t])
    }

    /// Transitions producing into `p`
    pub(crate) fn producers(&self, p: usize) -> BTreeSet<usize> {
        self.transitions()
            .filter(|&t| self.post[t].contains(&p))
            .collect()
    }

    /// Transitions consuming from `p`
    pub(crate) fn consumers(&self, p: usize) -> BTreeSet<usize> {
        self.transitions()
            .filter(|&t| self.pre[t].contains(&p))
            .collect()
    }

    /// The net of an eST-Miner result: one transition per activity of `acts`, silent start and
    /// end transitions with a source and a sink place, and the given places (activity names
    /// resolved by `id_of`), with the ids of these places
    pub(crate) fn from_est(
        acts: &[usize],
        places: &[DiscoveredPlace],
        id_of: &HashMap<&str, usize>,
    ) -> (Self, Vec<usize>) {
        let mut net = Net::empty();
        let mut trans: HashMap<usize, usize> = HashMap::new();
        for &a in acts {
            trans.insert(a, net.add_transition(Some(a)));
        }
        net.start = net.add_transition(None);
        net.end = net.add_transition(None);
        let source = net.add_place();
        let sink = net.add_place();
        net.pre[net.start].insert(source);
        net.post[net.end].insert(sink);
        net.initial.insert(source);
        net.fin.insert(sink);
        let ids = places
            .iter()
            .map(|dp| net.add_discovered(dp, &|n| id_of.get(n).and_then(|a| trans.get(a)).copied()))
            .collect();
        (net, ids)
    }

    /// Add a place given by activity names, `resolve` giving the transition of an activity (the
    /// start and end activities are the start and end transitions)
    pub(crate) fn add_discovered(
        &mut self,
        dp: &DiscoveredPlace,
        resolve: &dyn Fn(&str) -> Option<usize>,
    ) -> usize {
        let p = self.add_place();
        let transition = |net: &Net, name: &str| match name {
            START_ACTIVITY => net.start,
            END_ACTIVITY => net.end,
            n => resolve(n).expect("every activity has a transition"),
        };
        for i in &dp.inputs {
            let t = transition(self, i);
            self.post[t].insert(p);
        }
        for o in &dp.outputs {
            let t = transition(self, o);
            self.pre[t].insert(p);
        }
        p
    }

    /// The transition of each activity, if every activity has exactly one and the only silent
    /// transitions are start and end (a net from the eST-Miner)
    pub(crate) fn unique_transitions(&self) -> Option<HashMap<usize, usize>> {
        let mut map = HashMap::new();
        for t in self.transitions() {
            match self.label[t] {
                Some(a) => {
                    if map.insert(a, t).is_some() {
                        return None;
                    }
                }
                None if t == self.start || t == self.end => {}
                None => return None,
            }
        }
        Some(map)
    }

    /// The firing sequence of `trace` (with start and end), in a uniquely labeled net
    pub(crate) fn firing_sequence(
        &self,
        trace: &[usize],
        trans: &HashMap<usize, usize>,
    ) -> Option<Vec<usize>> {
        let mut seq = Vec::with_capacity(trace.len() + 2);
        seq.push(self.start);
        for a in trace {
            seq.push(*trans.get(a)?);
        }
        seq.push(self.end);
        Some(seq)
    }

    /// The tokens of `p` after each transition of `seq`, if `p` (initially empty) never holds
    /// more than one token, never lacks one and ends empty
    pub(crate) fn safe_tokens(&self, p: usize, seq: &[usize]) -> Option<Vec<u8>> {
        let mut tokens: u8 = 0;
        let mut out = Vec::with_capacity(seq.len());
        for &t in seq {
            if self.pre[t].contains(&p) {
                tokens = tokens.checked_sub(1)?;
            }
            if self.post[t].contains(&p) {
                tokens += 1;
                if tokens > 1 {
                    return None;
                }
            }
            out.push(tokens);
        }
        (tokens == 0).then_some(out)
    }

    /// Add `sub` (its places and transitions), returning the new ids of its places and
    /// transitions
    fn embed(&mut self, sub: &Net) -> (Vec<usize>, Vec<usize>) {
        let places: Vec<usize> = (0..sub.p_alive.len()).map(|_| self.add_place()).collect();
        let trans: Vec<usize> = (0..sub.label.len())
            .map(|t| self.add_transition(sub.label[t]))
            .collect();
        for (&alive, &q) in sub.p_alive.iter().zip(&places) {
            if !alive {
                self.p_alive[q] = false;
            }
        }
        for (t, &u) in trans.iter().enumerate() {
            if !sub.t_alive[t] {
                self.t_alive[u] = false;
                continue;
            }
            self.pre[u] = sub.pre[t].iter().map(|&p| places[p]).collect();
            self.post[u] = sub.post[t].iter().map(|&p| places[p]).collect();
        }
        (places, trans)
    }

    /// Replace place `p` and its one-looping transitions by the accepting net `sub`
    /// (Rennert, Mannel & van der Aalst, Def. 4.4)
    ///
    /// The other producers of `p` produce into the initially marked places of `sub`, its other
    /// consumers consume from the finally marked ones, and the transitions of `sub` get the other
    /// arcs of the looping transition with the same label.
    pub(crate) fn replace(&mut self, p: usize, sub: &Net) {
        let producers = self.producers(p);
        let consumers = self.consumers(p);
        let looping: BTreeSet<usize> = producers.intersection(&consumers).copied().collect();
        let (places, trans) = self.embed(sub);
        let initial: Vec<usize> = sub.initial.iter().map(|&q| places[q]).collect();
        let fin: Vec<usize> = sub.fin.iter().map(|&q| places[q]).collect();
        for &t in producers.difference(&looping) {
            self.post[t].extend(initial.iter().copied());
        }
        for &t in consumers.difference(&looping) {
            self.pre[t].extend(fin.iter().copied());
        }
        for &tl in &looping {
            let other_pre: Vec<usize> = self.pre[tl].iter().copied().filter(|&q| q != p).collect();
            let other_post: Vec<usize> =
                self.post[tl].iter().copied().filter(|&q| q != p).collect();
            for (s, &tr) in trans.iter().enumerate() {
                if sub.t_alive[s] && sub.label[s].is_some() && sub.label[s] == self.label[tl] {
                    self.pre[tr].extend(other_pre.iter().copied());
                    self.post[tr].extend(other_post.iter().copied());
                }
            }
        }
        for &tl in &looping {
            self.remove_transition(tl);
        }
        self.remove_place(p);
    }

    /// Fuse series places around silent transitions (Murata, "fusion of series places"), which
    /// does not change the traces the net accepts
    ///
    /// A silent `t` with the single input place `a` and the single output place `b` (neither
    /// marked initially or finally) is removed together with `a`, if `t` is the only consumer of
    /// `a`, or with `b`, if `t` is its only producer: the other place takes over the arcs.
    pub(crate) fn reduce_silent(&mut self) {
        loop {
            let mut changed = false;
            let silent: Vec<usize> = self
                .transitions()
                .filter(|&t| self.label[t].is_none())
                .collect();
            for t in silent {
                if !self.t_alive[t] || self.pre[t].len() != 1 || self.post[t].len() != 1 {
                    continue;
                }
                let a = *self.pre[t].iter().next().unwrap();
                let b = *self.post[t].iter().next().unwrap();
                let marked = |q: usize| self.initial.contains(&q) || self.fin.contains(&q);
                if a == b || marked(a) || marked(b) {
                    continue;
                }
                let (pa, ca) = (self.producers(a), self.consumers(a));
                let (pb, cb) = (self.producers(b), self.consumers(b));
                if ca.len() == 1 && pa.is_disjoint(&pb) {
                    // Every token of a moves to b: let a's producers produce into b directly
                    for &u in &pa {
                        self.post[u].insert(b);
                    }
                    self.remove_transition(t);
                    self.remove_place(a);
                    changed = true;
                } else if pb.len() == 1 && ca.is_disjoint(&cb) {
                    // b only receives the tokens of a: let b's consumers consume from a directly
                    for &u in &cb {
                        self.pre[u].insert(a);
                    }
                    self.remove_transition(t);
                    self.remove_place(b);
                    changed = true;
                }
            }
            if !changed {
                break;
            }
        }
    }

    /// The markings reachable from `markings` by silent transitions (up to a bound on the number
    /// of markings and tokens per place)
    fn silent_closure(&self, markings: HashSet<Vec<u8>>) -> HashSet<Vec<u8>> {
        const MAX_MARKINGS: usize = 100_000;
        const MAX_TOKENS: u8 = 8;
        let silent: Vec<usize> = self
            .transitions()
            .filter(|&t| self.label[t].is_none())
            .collect();
        let mut seen = markings.clone();
        let mut todo: Vec<Vec<u8>> = markings.into_iter().collect();
        while let Some(m) = todo.pop() {
            for &t in &silent {
                if let Some(next) = self.fire(&m, t, MAX_TOKENS) {
                    if seen.len() < MAX_MARKINGS && seen.insert(next.clone()) {
                        todo.push(next);
                    }
                }
            }
        }
        seen
    }

    fn fire(&self, m: &[u8], t: usize, max_tokens: u8) -> Option<Vec<u8>> {
        if self.pre[t].iter().any(|&p| m[p] == 0) {
            return None;
        }
        let mut next = m.to_vec();
        for &p in &self.pre[t] {
            next[p] -= 1;
        }
        for &p in &self.post[t] {
            if next[p] >= max_tokens {
                return None;
            }
            next[p] += 1;
        }
        Some(next)
    }

    fn marking(&self, places: &BTreeSet<usize>) -> Vec<u8> {
        let mut m = vec![0u8; self.p_alive.len()];
        for &p in places {
            m[p] = 1;
        }
        m
    }

    /// The markings reached by firing `trace` (silent transitions in between) from the initial
    /// marking
    fn after(&self, trace: &[usize]) -> HashSet<Vec<u8>> {
        let mut current = self.silent_closure(HashSet::from([self.marking(&self.initial)]));
        for &a in trace {
            let visible: Vec<usize> = self
                .transitions()
                .filter(|&t| self.label[t] == Some(a))
                .collect();
            let next: HashSet<Vec<u8>> = current
                .iter()
                .flat_map(|m| visible.iter().filter_map(move |&t| self.fire(m, t, 8)))
                .collect();
            if next.is_empty() {
                return next;
            }
            current = self.silent_closure(next);
        }
        current
    }

    /// Whether the net can replay `trace` from the initial to the final marking
    pub(crate) fn accepts(&self, trace: &[usize]) -> bool {
        self.after(trace).contains(&self.marking(&self.fin))
    }

    /// The accepted traces over `alphabet` of at most `max_len` activities
    #[cfg(test)]
    pub(crate) fn language(&self, alphabet: &[usize], max_len: usize) -> BTreeSet<Vec<usize>> {
        let fin = self.marking(&self.fin);
        let mut out = BTreeSet::new();
        let mut stack = vec![(
            Vec::new(),
            self.silent_closure(HashSet::from([self.marking(&self.initial)])),
        )];
        while let Some((word, markings)) = stack.pop() {
            if markings.contains(&fin) {
                out.insert(word.clone());
            }
            if word.len() == max_len {
                continue;
            }
            for &a in alphabet {
                let visible: Vec<usize> = self
                    .transitions()
                    .filter(|&t| self.label[t] == Some(a))
                    .collect();
                let next: HashSet<Vec<u8>> = markings
                    .iter()
                    .flat_map(|m| visible.iter().filter_map(move |&t| self.fire(m, t, 8)))
                    .collect();
                if !next.is_empty() {
                    let mut w = word.clone();
                    w.push(a);
                    stack.push((w, self.silent_closure(next)));
                }
            }
        }
        out
    }

    /// Number of places and transitions (alive)
    pub(crate) fn size(&self) -> (usize, usize) {
        (self.places().count(), self.transitions().count())
    }

    /// Convert to an [`AcceptingPetriNet`] with activity names `labels`
    pub(crate) fn to_accepting(&self, labels: &[String]) -> AcceptingPetriNet {
        let mut pn = PetriNet::new();
        let mut tid = HashMap::new();
        let mut silent = 0;
        for t in self.transitions() {
            let id = match self.label[t] {
                Some(a) => pn.add_transition(Some(labels[a].clone()), None),
                None => {
                    let name = if t == self.start {
                        START_ACTIVITY.to_string()
                    } else if t == self.end {
                        END_ACTIVITY.to_string()
                    } else {
                        silent += 1;
                        format!("tau_{silent}")
                    };
                    pn.add_transition(None, Some(name))
                }
            };
            tid.insert(t, id);
        }
        let mut pid = HashMap::new();
        for p in self.places() {
            let name = if self.initial.contains(&p) {
                Some("source".to_string())
            } else if self.fin.contains(&p) {
                Some("sink".to_string())
            } else {
                None
            };
            pid.insert(p, pn.add_place(name));
        }
        for t in self.transitions() {
            for p in &self.pre[t] {
                pn.add_arc(ArcType::place_to_transition(pid[p], tid[&t]), None);
            }
            for p in &self.post[t] {
                pn.add_arc(ArcType::transition_to_place(tid[&t], pid[p]), None);
            }
        }
        let initial = Marking::from_iter(self.initial.iter().map(|p| (pid[p], 1)));
        let fin = Marking::from_iter(self.fin.iter().map(|p| (pid[p], 1)));
        AcceptingPetriNet::new(pn, initial, fin)
    }

    /// Whether the net is a flower: its places (besides the initially and finally marked ones)
    /// let every activity fire any number of times, in any order, so it restricts nothing
    pub(crate) fn is_flower(&self) -> bool {
        let visible: BTreeSet<usize> = self
            .transitions()
            .filter(|&t| self.label[t].is_some())
            .collect();
        self.places()
            .filter(|p| !self.initial.contains(p) && !self.fin.contains(p))
            .all(|p| {
                let (producers, consumers) = (self.producers(p), self.consumers(p));
                visible.is_subset(&producers)
                    && visible.is_subset(&consumers)
                    && producers.contains(&self.start)
                    && consumers.contains(&self.end)
            })
    }

    /// Add a silent transition from the initially to the finally marked places, so the net also
    /// accepts the empty trace
    pub(crate) fn add_skip(&mut self) {
        let t = self.add_transition(None);
        self.pre[t] = self.initial.clone();
        self.post[t] = self.fin.clone();
    }
}
