//! Construction of the returned accepting Petri net
//!
//! One transition per activity. The artificial start and end activities become silent
//! transitions: a source place (initially marked) feeds the start transition, and the end
//! transition feeds a sink place (marked in the final marking). Transitions and places are added
//! in name order, so the net (including its ids) is the same on every run.

use crate::core::{
    process_models::case_centric::petri_net::{ArcType, Marking, TransitionID},
    AcceptingPetriNet, PetriNet,
};

use super::{
    act_set::{Act, ActSet},
    place::Place,
};

/// Build the net over the activities `names` (without `removed`) and the given places
///
/// With `label_start_end`, the start and end transitions get their activity names as labels
/// instead of being silent.
pub(crate) fn build_net<const W: usize>(
    names: &[String],
    start: Act,
    end: Act,
    removed: ActSet<W>,
    places: &[Place<W>],
    label_start_end: bool,
) -> AcceptingPetriNet {
    let mut pn = PetriNet::new();
    let mut acts: Vec<Act> = (0..names.len() as Act)
        .filter(|a| !removed.contains(*a) || *a == start || *a == end)
        .collect();
    acts.sort_by(|a, b| names[*a as usize].cmp(&names[*b as usize]));
    let mut transitions: Vec<Option<TransitionID>> = vec![None; names.len()];
    for a in acts {
        let name = names[a as usize].clone();
        let t = if (a == start || a == end) && !label_start_end {
            pn.add_transition(None, Some(name))
        } else {
            pn.add_transition(Some(name), None)
        };
        transitions[a as usize] = Some(t);
    }
    let source = pn.add_place(Some("source".to_string()));
    let sink = pn.add_place(Some("sink".to_string()));
    pn.add_arc(
        ArcType::place_to_transition(source, transitions[start as usize].unwrap()),
        None,
    );
    pn.add_arc(
        ArcType::transition_to_place(transitions[end as usize].unwrap(), sink),
        None,
    );
    let mut sorted: Vec<(Vec<String>, Vec<String>, Place<W>)> = places
        .iter()
        .map(|p| {
            let (i, o) = p.names(names);
            (i, o, *p)
        })
        .collect();
    sorted.sort();
    sorted.dedup_by(|a, b| a.2 == b.2);
    for (_, _, p) in sorted {
        let id = pn.add_place(None);
        for a in p.input.iter() {
            if let Some(t) = transitions[a as usize] {
                pn.add_arc(ArcType::transition_to_place(t, id), None);
            }
        }
        for a in p.output.iter() {
            if let Some(t) = transitions[a as usize] {
                pn.add_arc(ArcType::place_to_transition(id, t), None);
            }
        }
    }
    let initial = Marking::from_iter([(source, 1)]);
    let final_marking = Marking::from_iter([(sink, 1)]);
    AcceptingPetriNet::new(pn, initial, final_marking)
}
