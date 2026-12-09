//! Port of CouchDB's src/couch/test/eunit/couch_key_tree_prop_tests.erl to proptest.
//!
//! Trees are generated from a seed with a small PRNG (unique u64 keys, up to 3 children per
//! node, children sorted, a random start position), in place of the PropEr generators.

use std::collections::{BTreeMap, BTreeSet};

use lounge_revtree::keytree::{self, MergeResult, Node, Tree, TreeValue};
use proptest::prelude::*;

#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord)]
enum V {
    Missing,
    X,
}
impl TreeValue for V {
    fn is_available(&self) -> bool {
        false
    }
    fn is_missing(&self) -> bool {
        matches!(self, V::Missing)
    }
}

type K = u64;
type T = Tree<K, V>;
type N = Node<K, V>;

struct Rng(u64);
impl Rng {
    fn next(&mut self) -> u64 {
        // splitmix64
        self.0 = self.0.wrapping_add(0x9E37_79B9_7F4A_7C15);
        let mut z = self.0;
        z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
        z ^ (z >> 31)
    }
    fn range(&mut self, lo: u64, hi: u64) -> u64 {
        lo + self.next() % (hi - lo + 1)
    }
}

fn fresh_key(rng: &mut Rng, used: &mut BTreeSet<K>) -> K {
    loop {
        let k = rng.next() % 1_000_000_000;
        if used.insert(k) {
            return k;
        }
    }
}

fn gen_node(rng: &mut Rng, used: &mut BTreeSet<K>, budget: &mut u64, height: u32) -> N {
    let key = fresh_key(rng, used);
    let mut children = Vec::new();
    if height > 0 {
        let n = rng.range(0, 3);
        for _ in 0..n {
            if *budget == 0 {
                break;
            }
            *budget -= 1;
            children.push(gen_node(rng, used, budget, height - 1));
        }
    }
    children.sort_by_key(|c: &N| c.key);
    Node::new(key, V::X, children)
}

/// A one-tree rev tree (as g_revtree generates), with a random stem depth as start position.
fn gen_revtree(seed: u64) -> Vec<T> {
    let mut rng = Rng(seed);
    let mut used = BTreeSet::new();
    let mut budget = rng.range(0, 60);
    let height = rng.range(1, 12) as u32;
    let start = rng.range(1, 4);
    vec![Tree::new(start, gen_node(&mut rng, &mut used, &mut budget, height))]
}

/// `path(Start, Revs, Value)`: internal nodes missing, the leaf gets `value`.
fn path(start: u64, revs_root_first: &[K], value: V) -> T {
    let leaf_first: Vec<(K, V)> = revs_root_first
        .iter()
        .rev()
        .enumerate()
        .map(|(i, k)| (*k, if i == 0 { value.clone() } else { V::Missing }))
        .collect();
    keytree::path_to_tree(start, &leaf_first)
}

fn keylist(tree: &[T]) -> Vec<K> {
    keytree::fold(tree, Vec::new(), |mut acc, _, k, _, _| {
        acc.push(*k);
        acc
    })
}

fn uniq(mut v: Vec<K>) -> Vec<K> {
    v.sort();
    v.dedup();
    v
}

fn leaves(tree: &[T]) -> Vec<K> {
    uniq(keytree::fold(tree, Vec::new(), |mut acc, _, k, _, leaf| {
        if leaf {
            acc.push(*k);
        }
        acc
    }))
}

/// No key repeated at one level, and children sorted (`valid_revtree/1`).
fn valid_revtree(tree: &[T]) -> bool {
    let mut levels: BTreeMap<u64, Vec<K>> = BTreeMap::new();
    keytree::fold(tree, (), |(), pos, k, _, _| levels.entry(pos).or_default().push(*k));
    let no_repeats = levels.values().all(|ks| uniq(ks.clone()).len() == ks.len());
    fn sorted(n: &N) -> bool {
        n.children.windows(2).all(|w| w[0].key <= w[1].key) && n.children.iter().all(sorted)
    }
    no_repeats && tree.iter().all(|t| sorted(&t.root))
}

fn node_depth(n: &N) -> u64 {
    1 + n.children.iter().map(node_depth).max().unwrap_or(0)
}
/// Absolute position of the deepest node (`depth/1`).
fn depth(tree: &[T]) -> u64 {
    tree.iter().map(|t| t.pos - 1 + node_depth(&t.root)).max().unwrap_or(0)
}
/// Longest root-to-leaf node count (`real_depth/1`).
fn real_depth(tree: &[T]) -> u64 {
    tree.iter().map(|t| node_depth(&t.root)).max().unwrap_or(0)
}

/// Leaf key -> keys from its parent up to the root (`paths/1`).
fn paths(tree: &[T]) -> BTreeMap<K, Vec<K>> {
    let mut out = BTreeMap::new();
    for (_, p) in keytree::get_all_leafs_full(tree) {
        let ks: Vec<K> = p.iter().map(|(k, _)| *k).collect();
        assert!(out.insert(ks[0], ks[1..].to_vec()).is_none(), "duplicate leaf");
    }
    out
}

/// A tree, and the root-first (key, value) path from one of its roots down to some node.
fn with_path(seed: u64) -> (Vec<T>, u64, Vec<(K, V)>) {
    let tree = gen_revtree(seed);
    let mut rng = Rng(seed ^ 0x5555);
    let leafs = keytree::get_all_leafs_full(&tree);
    let (pos, lp) = &leafs[(rng.next() % leafs.len() as u64) as usize];
    let drop = rng.range(0, lp.len() as u64 - 1) as usize;
    let start = pos + 1 - lp.len() as u64;
    let mut root_first: Vec<(K, V)> = lp[drop..].to_vec();
    root_first.reverse();
    (tree, start, root_first)
}

fn path_with_values(start: u64, root_first: &[(K, V)]) -> T {
    let mut leaf_first = root_first.to_vec();
    leaf_first.reverse();
    keytree::path_to_tree(start, &leaf_first)
}

proptest! {
    #![proptest_config(ProptestConfig::with_cases(500))]

    #[test]
    fn merge_with_subset_of_own_nodes(seed in any::<u64>()) {
        let (tree, start, revs) = with_path(seed);
        let (merged, result) = keytree::merge(&tree, &path_with_values(start, &revs));
        prop_assert_eq!(result, MergeResult::InternalNode);
        prop_assert_eq!(merged, tree);
    }

    #[test]
    fn merge_random_nodes(seed in any::<u64>(), len in 1usize..=20, start in 1u64..=5) {
        let tree = gen_revtree(seed);
        let mut rng = Rng(!seed);
        let revs: Vec<K> = (0..len).map(|_| rng.next() % 1_000_000_000).collect::<BTreeSet<_>>().into_iter().collect();
        let (merged, _) = keytree::merge(&tree, &path(start, &revs, V::X));
        prop_assert!(valid_revtree(&merged));
    }

    #[test]
    fn merge_some_existing_some_new(seed in any::<u64>(), n in 1usize..=5) {
        let (tree, start, mut revs) = with_path(seed);
        let mut rng = Rng(seed.rotate_left(7));
        let mut used: BTreeSet<K> = keylist(&tree).into_iter().collect();
        for _ in 0..n {
            revs.push((fresh_key(&mut rng, &mut used), V::X));
        }
        let p = path_with_values(start, &revs);
        let (merged, result) = keytree::merge(&tree, &p);
        prop_assert!(matches!(result, MergeResult::NewLeaf | MergeResult::NewBranch));
        let mut both = tree.clone();
        both.push(p);
        prop_assert_eq!(uniq(keylist(&both)), uniq(keylist(&merged)));
        prop_assert!(valid_revtree(&merged));
    }

    #[test]
    fn no_change_stemming_deeper_than_current_depth(seed in any::<u64>()) {
        let tree = gen_revtree(seed);
        let stemmed = keytree::stem(&tree, depth(&tree) as usize + 1);
        prop_assert_eq!(uniq(keylist(&stemmed)), uniq(keylist(&tree)));
    }

    #[test]
    fn stemming_results_in_same_or_less_total_revs(seed in any::<u64>(), d in 1usize..=20) {
        let tree = gen_revtree(seed);
        let stemmed = keytree::stem(&tree, d);
        let keys = keylist(&stemmed);
        prop_assert_eq!(keys.len(), uniq(keys.clone()).len());
        prop_assert!(keys.len() <= uniq(keylist(&tree)).len());
        prop_assert!(real_depth(&tree) >= real_depth(&stemmed));
    }

    #[test]
    fn stem_path_expect_size_to_get_smaller(seed in any::<u64>(), len in 4usize..=30, start in 1u64..=5, d in 1usize..=3) {
        let mut rng = Rng(seed);
        let mut used = BTreeSet::new();
        let mut revs: Vec<K> = (0..len).map(|_| fresh_key(&mut rng, &mut used)).collect();
        revs.sort();
        let tree = vec![path(start, &revs, V::X)];
        let stemmed = keytree::stem(&tree, d);
        prop_assert!(uniq(keylist(&tree)).len() > uniq(keylist(&stemmed)).len());
        prop_assert_eq!(real_depth(&stemmed), d as u64);
    }

    #[test]
    fn after_stemming_all_leaves_are_present(seed in any::<u64>(), d in 1usize..=20) {
        let tree = gen_revtree(seed);
        let stemmed = keytree::stem(&tree, d);
        prop_assert!(valid_revtree(&stemmed));
        prop_assert!(real_depth(&tree) >= real_depth(&stemmed));
        prop_assert_eq!(leaves(&tree), leaves(&stemmed));
    }

    #[test]
    fn after_stemming_paths_are_shorter(seed in any::<u64>(), d in 2usize..=10) {
        let tree = gen_revtree(seed);
        let old = paths(&tree);
        let stemmed = keytree::stem(&tree, d);
        prop_assert!(valid_revtree(&stemmed));
        for (leaf, p) in paths(&stemmed) {
            prop_assert!(p.len() <= old[&leaf].len());
        }
    }

    #[test]
    fn leaf_count_and_get_leafs(seed in any::<u64>()) {
        let tree = gen_revtree(seed);
        prop_assert_eq!(leaves(&tree).len(), keytree::count_leafs(&tree));
        let got = uniq(keytree::get_all_leafs(&tree).into_iter().map(|(_, (_, p))| p[0]).collect());
        prop_assert_eq!(got, leaves(&tree));
    }

    /// History arrives as two fragments 1..N1 and S..T with a gap; then a full path 1..Tip
    /// connects them. After merging and stemming, every leaf has a value and T is the only leaf.
    #[test]
    fn stem_connect_fragments(n1 in 1u64..=4, gap in 0u64..=3, n2 in 1u64..=5, tip_off in 0u64..=4) {
        let s = n1 + gap + 1;
        let t = s + n2 - 1;
        let tip = s + tip_off.min(n2 - 1);
        let f1 = path(1, &(1..=n1).collect::<Vec<_>>(), V::X);
        let f2 = path(s, &(s..=t).collect::<Vec<_>>(), V::X);
        let tree = keytree::merge(&[f1], &f2).0;
        for stored in [true, false] {
            for d in 1..=(t as usize + 1) {
                let value = if !stored || tip == t { V::X } else { V::Missing };
                let (merged, _) = keytree::merge(&tree, &path(1, &(1..=tip).collect::<Vec<_>>(), value));
                let stemmed = keytree::stem(&merged, d);
                prop_assert!(valid_revtree(&stemmed), "stored={} depth={}", stored, d);
                let without_value: Vec<_> = keytree::get_all_leafs(&stemmed).into_iter().filter(|(v, _)| *v == V::Missing).collect();
                prop_assert!(without_value.is_empty(), "stored={} depth={}", stored, d);
                prop_assert_eq!(leaves(&stemmed), vec![t]);
            }
        }
    }

    /// Stemming a tree with a duplicate fragment appended gives the same result as without it,
    /// and stemming again changes nothing.
    #[test]
    fn stem_with_dupes_same_as_without(seed in any::<u64>(), d in 1usize..=20) {
        let tree = gen_revtree(seed);
        let mut rng = Rng(seed ^ 0xABCD);
        let leafs = keytree::get_all_leafs_full(&tree);
        let (pos, lp) = &leafs[(rng.next() % leafs.len() as u64) as usize];
        let len = lp.len() as u64;
        let (i, j) = (rng.range(1, len), rng.range(1, len));
        let first = i.min(j);
        let count = i.max(j) - first + 1;
        let revs: Vec<K> = lp.iter().rev().map(|(k, _)| *k).collect();
        let start = pos + 1 - len + first - 1;
        let fragment = path(start, &revs[(first - 1) as usize..(first - 1 + count) as usize], V::X);
        let stemmed = keytree::stem(&tree, d);
        let mut with_frag = tree.clone();
        with_frag.push(fragment);
        let with_dup = keytree::stem(&with_frag, d);
        prop_assert_eq!(&stemmed, &with_dup);
        prop_assert_eq!(keytree::stem(&with_dup, d), with_dup);
    }
}
