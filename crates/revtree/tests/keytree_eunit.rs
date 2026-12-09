//! One-to-one port of CouchDB's src/couch/test/eunit/couch_key_tree_tests.erl.
//!
//! Erlang strings become `&str` keys; the values "foo", "bar", ... become `V::S`, and `[]`
//! (`?REV_MISSING`) becomes `V::Missing`, which sorts first as `[]` does in Erlang.

use lounge_revtree::keytree::{self, MergeResult, Node, PosKey, RevTree, Tree, TreeValue};
use MergeResult::*;

#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord)]
enum V {
    Missing,
    S(&'static str),
}
impl TreeValue for V {
    fn is_available(&self) -> bool {
        false
    }
    fn is_missing(&self) -> bool {
        matches!(self, V::Missing)
    }
}

type K = &'static str;
type N = Node<K, V>;
type T = Tree<K, V>;

fn v(s: &'static str) -> V {
    if s.is_empty() {
        V::Missing
    } else {
        V::S(s)
    }
}
fn n(k: K, val: &'static str, c: Vec<N>) -> N {
    Node::new(k, v(val), c)
}
fn t(pos: u64, root: N) -> T {
    Tree::new(pos, root)
}

const DEPTH: usize = 10;

fn merge_and_stem(tree: &[T], path: &T) -> (RevTree<K, V>, MergeResult) {
    let (merged, result) = keytree::merge(tree, path);
    (keytree::stem(&merged, DEPTH), result)
}

fn one() -> T {
    t(1, n("1", "foo", vec![]))
}
fn two_sibs() -> Vec<T> {
    vec![t(1, n("1", "foo", vec![])), t(1, n("2", "foo", vec![]))]
}
fn two_child() -> T {
    t(1, n("1", "foo", vec![n("1a", "bar", vec![n("1aa", "bar", vec![])])]))
}
fn two_child_sibs() -> T {
    t(1, n("1", "foo", vec![n("1a", "bar", vec![]), n("1b", "bar", vec![])]))
}
fn two_child_sibs0() -> Vec<T> {
    vec![t(
        0,
        n("1", "foo", vec![n("1a", "bar", vec![]), n("1b", "bar", vec![])]),
    )]
}
fn stemmed1() -> Vec<T> {
    vec![t(1, n("1a", "bar", vec![n("1aa", "bar", vec![])]))]
}

// ---- merge ----------------------------------------------------------------------------------

#[test]
fn should_merge_with_empty_tree() {
    assert_eq!(merge_and_stem(&[], &one()), (vec![one()], NewLeaf));
}

#[test]
fn should_merge_reflexive() {
    assert_eq!(merge_and_stem(&[one()], &one()), (vec![one()], InternalNode));
}

#[test]
fn should_merge_prefix_of_a_tree_with_tree() {
    assert_eq!(merge_and_stem(&two_sibs(), &one()), (two_sibs(), InternalNode));
}

#[test]
fn should_produce_conflict_on_merge_with_unrelated_branch() {
    let three = t(1, n("3", "foo", vec![]));
    let mut three_sibs = two_sibs();
    three_sibs.push(three.clone());
    assert_eq!(merge_and_stem(&two_sibs(), &three), (three_sibs, NewBranch));
}

#[test]
fn should_merge_reflexive_for_child_nodes() {
    assert_eq!(
        merge_and_stem(&[two_child()], &two_child()),
        (vec![two_child()], InternalNode)
    );
}

fn leaf_to_path((value, (start, keys)): (V, (u64, Vec<K>))) -> T {
    // keys are leaf first; build root -> leaf with missing values above the leaf
    let path: Vec<(K, V)> = keys
        .iter()
        .enumerate()
        .map(|(i, k)| (*k, if i == 0 { value.clone() } else { V::Missing }))
        .collect();
    keytree::path_to_tree(start + 1 - keys.len() as u64, &path)
}

#[test]
fn should_merge_tree_to_itself() {
    let tcs = two_child_sibs();
    let leafs = keytree::get_all_leafs(std::slice::from_ref(&tcs));
    let mut acc = vec![tcs.clone()];
    for leaf in leafs {
        let (new_tree, result) = merge_and_stem(&acc, &leaf_to_path(leaf));
        assert_eq!(result, InternalNode);
        acc = new_tree;
    }
    assert_eq!(acc, vec![tcs]);
}

#[test]
fn should_merge_tree_of_odd_length() {
    let plus = t(
        1,
        n(
            "1",
            "foo",
            vec![n("1a", "bar", vec![n("1aa", "bar", vec![])]), n("1b", "bar", vec![])],
        ),
    );
    assert_eq!(merge_and_stem(&[two_child_sibs()], &two_child()), (vec![plus], NewLeaf));
}

#[test]
fn should_merge_tree_with_stem() {
    let stemmed = t(2, n("1a", "bar", vec![]));
    assert_eq!(
        merge_and_stem(&[two_child_sibs()], &stemmed),
        (vec![two_child_sibs()], InternalNode)
    );
}

#[test]
fn should_merge_with_stem_at_deeper_level() {
    let stemmed = t(3, n("1bb", "boo", vec![]));
    let tcs = t(
        1,
        n(
            "1",
            "foo",
            vec![n("1a", "bar", vec![]), n("1b", "bar", vec![n("1bb", "boo", vec![])])],
        ),
    );
    assert_eq!(
        merge_and_stem(std::slice::from_ref(&tcs), &stemmed),
        (vec![tcs], InternalNode)
    );
}

#[test]
fn should_merge_with_stem_at_deeper_level_with_deeper_paths() {
    let stemmed = t(3, n("1bb", "boo", vec![]));
    let sibs = vec![
        t(2, n("1a", "bar", vec![])),
        t(2, n("1b", "bar", vec![n("1bb", "boo", vec![])])),
    ];
    assert_eq!(merge_and_stem(&sibs, &stemmed), (sibs, InternalNode));
}

#[test]
fn should_merge_single_tree_with_deeper_stem() {
    let stemmed = t(3, n("1aa", "bar", vec![]));
    assert_eq!(
        merge_and_stem(&[two_child()], &stemmed),
        (vec![two_child()], InternalNode)
    );
}

#[test]
fn should_merge_tree_with_large_stem() {
    let stemmed = t(2, n("1a", "bar", vec![n("1aa", "bar", vec![])]));
    assert_eq!(
        merge_and_stem(&[two_child()], &stemmed),
        (vec![two_child()], InternalNode)
    );
}

#[test]
fn should_merge_stems() {
    let a = t(2, n("1a", "bar", vec![n("1aa", "bar", vec![])]));
    let b = t(3, n("1aa", "bar", vec![]));
    assert_eq!(merge_and_stem(std::slice::from_ref(&a), &b), (vec![a], InternalNode));
}

#[test]
fn should_create_conflicts_on_merge() {
    let one_child = t(1, n("1", "foo", vec![n("1a", "bar", vec![])]));
    let stemmed = t(3, n("1aa", "bar", vec![]));
    assert_eq!(
        merge_and_stem(std::slice::from_ref(&one_child), &stemmed),
        (vec![one_child, stemmed], NewBranch)
    );
}

#[test]
fn should_create_no_conflicts_on_merge() {
    let one_child = t(1, n("1", "foo", vec![n("1a", "bar", vec![])]));
    let stemmed = t(3, n("1aa", "bar", vec![]));
    assert_eq!(
        merge_and_stem(&[one_child, stemmed], &two_child()),
        (vec![two_child()], NewLeaf)
    );
}

#[test]
fn should_ignore_conflicting_branch() {
    // COUCHDB-902
    let foo = t(
        1,
        n(
            "foo",
            "val1",
            vec![n("foo2", "val2", vec![]), n("foo3", "val3", vec![])],
        ),
    );
    let bar = t(1, n("foo", "", vec![n("foo3", "", vec![n("foo4", "val4", vec![])])]));
    let foobar = t(
        1,
        n(
            "foo",
            "val1",
            vec![
                n("foo2", "val2", vec![]),
                n("foo3", "val3", vec![n("foo4", "val4", vec![])]),
            ],
        ),
    );
    assert_eq!(merge_and_stem(&[foo], &bar), (vec![foobar], NewLeaf));
}

// ---- find_missing ---------------------------------------------------------------------------

#[test]
fn should_not_find_missing_leaves() {
    assert_eq!(
        keytree::find_missing(&two_child_sibs0(), &[(0, "1"), (1, "1a")]),
        vec![]
    );
}

#[test]
fn should_find_missing_leaves() {
    let stemmed2 = vec![t(2, n("1aa", "bar", vec![]))];
    assert_eq!(
        keytree::find_missing(&two_child_sibs0(), &[(0, "1"), (0, "10"), (1, "1a"), (100, "x")]),
        vec![(0, "10"), (100, "x")]
    );
    assert_eq!(
        keytree::find_missing(&stemmed1(), &[(0, "1"), (1, "1a"), (100, "x")]),
        vec![(0, "1"), (100, "x")]
    );
    assert_eq!(
        keytree::find_missing(&stemmed2, &[(0, "1"), (1, "1a"), (100, "x")]),
        vec![(0, "1"), (1, "1a"), (100, "x")]
    );
}

/// A small deterministic PRNG (xorshift64*), in place of Erlang's rand with a fixed seed.
struct Rng(u64);
impl Rng {
    fn next(&mut self) -> u64 {
        self.0 ^= self.0 >> 12;
        self.0 ^= self.0 << 25;
        self.0 ^= self.0 >> 27;
        self.0.wrapping_mul(0x2545_F491_4F6C_DD1D)
    }
    fn below(&mut self, n: u64) -> u64 {
        self.next() % n
    }
    fn rev(&mut self) -> String {
        format!("{:016x}{:016x}", self.next(), self.next())
    }
}

/// A random tree of `size` nodes: each new node extends a random leaf, or with probability
/// `branch` starts a new branch under a random node (as test_util:revtree_generate does).
fn generate(size: usize, branch: f64, rng: &mut Rng) -> Vec<Tree<String, V>> {
    // nodes as (pos, key, parent index)
    let mut nodes: Vec<(u64, String, Option<usize>)> = vec![(1, rng.rev(), None)];
    let mut leaves: Vec<usize> = vec![0];
    while nodes.len() < size {
        let new_branch = (rng.below(1_000_000) as f64) < branch * 1_000_000.0;
        let parent = if new_branch {
            rng.below(nodes.len() as u64) as usize
        } else {
            let i = rng.below(leaves.len() as u64) as usize;
            leaves.swap_remove(i)
        };
        let pos = nodes[parent].0 + 1;
        nodes.push((pos, rng.rev(), Some(parent)));
        leaves.retain(|&l| l != parent);
        leaves.push(nodes.len() - 1);
    }
    // merge each leaf path
    let mut tree: Vec<Tree<String, V>> = Vec::new();
    for &leaf in &leaves {
        let mut path = Vec::new();
        let mut cur = Some(leaf);
        while let Some(i) = cur {
            path.push((nodes[i].1.clone(), V::S("x")));
            cur = nodes[i].2;
        }
        tree = keytree::merge(&tree, &keytree::path_to_tree(1, &path)).0;
    }
    tree
}

fn all_revs(tree: &[Tree<String, V>]) -> Vec<PosKey<String>> {
    keytree::fold(tree, Vec::new(), |mut acc, pos, k, _, _| {
        acc.push((pos, k.clone()));
        acc
    })
}

#[test]
fn should_not_find_missing_leaves_large_test() {
    let mut rng = Rng(0x1647_0841_7373_5113);
    let tree = generate(1000, 0.2, &mut rng);
    let mut revs = all_revs(&tree);
    assert_eq!(revs.len(), 1000);
    for i in (1..revs.len()).rev() {
        let j = rng.below(i as u64 + 1) as usize;
        revs.swap(i, j);
    }
    assert_eq!(keytree::find_missing(&tree, &revs), vec![]);
}

#[test]
fn should_find_missing_leaves_large_test() {
    let mut rng = Rng(0x1647_0841_7373_5113);
    let tree = generate(1000, 0.2, &mut rng);
    let revs: Vec<PosKey<String>> = (0..1000).map(|_| (rng.below(1000) + 1, rng.rev())).collect();
    let mut missing = keytree::find_missing(&tree, &revs);
    let mut expected = revs.clone();
    missing.sort();
    expected.sort();
    assert_eq!(missing, expected);
}

// ---- remove_leafs ---------------------------------------------------------------------------

#[test]
fn should_have_no_effect_on_removing_no_leaves() {
    assert_eq!(
        keytree::remove_leafs(&two_child_sibs0(), &[]),
        (two_child_sibs0(), vec![])
    );
}

#[test]
fn should_have_no_effect_on_removing_non_existant_branch() {
    assert_eq!(
        keytree::remove_leafs(&two_child_sibs0(), &[(0, "1")]),
        (two_child_sibs0(), vec![])
    );
}

#[test]
fn should_remove_leaf() {
    let one_child = vec![t(0, n("1", "foo", vec![n("1a", "bar", vec![])]))];
    assert_eq!(
        keytree::remove_leafs(&two_child_sibs0(), &[(1, "1b")]),
        (one_child, vec![(1, "1b")])
    );
}

#[test]
fn should_produce_empty_tree_on_removing_all_leaves() {
    assert_eq!(
        keytree::remove_leafs(&two_child_sibs0(), &[(1, "1b"), (1, "1a")]),
        (vec![], vec![(1, "1b"), (1, "1a")])
    );
}

#[test]
fn should_have_no_effect_on_removing_non_existant_node() {
    assert_eq!(keytree::remove_leafs(&stemmed1(), &[(1, "1a")]), (stemmed1(), vec![]));
}

#[test]
fn should_produce_empty_tree_on_removing_last_leaf() {
    assert_eq!(
        keytree::remove_leafs(&stemmed1(), &[(2, "1aa")]),
        (vec![], vec![(2, "1aa")])
    );
}

// ---- getting leaves -------------------------------------------------------------------------

#[test]
fn should_extract_subtree() {
    assert_eq!(
        keytree::get(&two_child_sibs0(), &[(0, "1")]),
        (vec![(v("foo"), (0, vec!["1"]))], vec![])
    );
}

#[test]
fn should_extract_subsubtree() {
    assert_eq!(
        keytree::get(&two_child_sibs0(), &[(1, "1a")]),
        (vec![(v("bar"), (1, vec!["1a", "1"]))], vec![])
    );
}

#[test]
fn should_gather_non_existant_leaf() {
    assert_eq!(
        keytree::get_key_leafs(&two_child_sibs0(), &[(0, "x")]),
        (vec![], vec![(0, "x")])
    );
}

#[test]
fn should_gather_leaf() {
    assert_eq!(
        keytree::get_key_leafs(&two_child_sibs0(), &[(1, "1a")]),
        (vec![(v("bar"), (1, vec!["1a", "1"]))], vec![])
    );
}

#[test]
fn shoul_gather_multiple_leaves() {
    assert_eq!(
        keytree::get_key_leafs(&two_child_sibs0(), &[(0, "1")]),
        (
            vec![(v("bar"), (1, vec!["1a", "1"])), (v("bar"), (1, vec!["1b", "1"]))],
            vec![]
        )
    );
}

#[test]
fn should_gather_single_leaf_for_multiple_revs() {
    let one_child = vec![t(0, n("1", "foo", vec![n("1a", "bar", vec![])]))];
    assert_eq!(
        keytree::get_key_leafs(&one_child, &[(0, "1"), (1, "1a")]),
        (vec![(v("bar"), (1, vec!["1a", "1"]))], vec![])
    );
}

#[test]
fn should_gather_multiple_for_multiple_revs() {
    assert_eq!(
        keytree::get_key_leafs(&two_child_sibs0(), &[(0, "1"), (1, "1a")]),
        (
            vec![(v("bar"), (1, vec!["1a", "1"])), (v("bar"), (1, vec!["1b", "1"]))],
            vec![]
        )
    );
}

#[test]
fn should_retrieve_full_key_path() {
    assert_eq!(
        keytree::get_full_key_paths(&two_child_sibs0(), &[(0, "1")]),
        (vec![(0, vec![("1", v("foo"))])], vec![])
    );
}

#[test]
fn should_retrieve_full_key_path_for_node() {
    assert_eq!(
        keytree::get_full_key_paths(&two_child_sibs0(), &[(1, "1a")]),
        (vec![(1, vec![("1a", v("bar")), ("1", v("foo"))])], vec![])
    );
}

#[test]
fn should_retrieve_leaves_with_parent_node() {
    assert_eq!(
        keytree::get_all_leafs_full(&stemmed1()),
        vec![(2, vec![("1aa", v("bar")), ("1a", v("bar"))])]
    );
    assert_eq!(
        keytree::get_all_leafs_full(&two_child_sibs0()),
        vec![
            (1, vec![("1a", v("bar")), ("1", v("foo"))]),
            (1, vec![("1b", v("bar")), ("1", v("foo"))])
        ]
    );
}

#[test]
fn should_retrieve_all_leaves() {
    assert_eq!(
        keytree::get_all_leafs(&stemmed1()),
        vec![(v("bar"), (2, vec!["1aa", "1a"]))]
    );
    assert_eq!(
        keytree::get_all_leafs(&two_child_sibs0()),
        vec![(v("bar"), (1, vec!["1a", "1"])), (v("bar"), (1, vec!["1b", "1"]))]
    );
}

// ---- counting -------------------------------------------------------------------------------

#[test]
fn leaf_counting() {
    assert_eq!(keytree::count_leafs::<K, V>(&[]), 0);
    assert_eq!(keytree::count_leafs(&[t(0, n("1", "foo", vec![]))]), 1);
    assert_eq!(keytree::count_leafs(&two_child_sibs0()), 2);
    assert_eq!(keytree::count_leafs(&[t(2, n("1bb", "boo", vec![]))]), 1);
}

// ---- stemming -------------------------------------------------------------------------------

fn two_child0() -> Vec<T> {
    vec![t(0, n("1", "foo", vec![n("1a", "bar", vec![n("1aa", "bar", vec![])])]))]
}

#[test]
fn should_have_no_effect_for_stemming_more_levels_than_exists() {
    assert_eq!(keytree::stem(&two_child0(), 3), two_child0());
}

#[test]
fn should_return_one_deepest_node() {
    assert_eq!(keytree::stem(&two_child0(), 1), vec![t(2, n("1aa", "bar", vec![]))]);
}

#[test]
fn should_return_two_deepest_nodes() {
    assert_eq!(keytree::stem(&two_child0(), 2), stemmed1());
}
