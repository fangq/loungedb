//! Port of CouchDB's `couch_key_tree` (src/couch/src/couch_key_tree.erl).
//!
//! A key tree is the edit history of a document: a forest of `(start position, node)` pairs,
//! where each node has a key (a revision id), a value, and children sorted by key. A tree that
//! lost its root by stemming starts at a position greater than the original.
//!
//! The functions follow the Erlang code clause by clause, including the order of their results,
//! so that the original eunit tests port one to one. Trees are compared and sorted with the
//! derived `Ord` (position, then key, then value, then children), which matches Erlang's term
//! order for the `{Pos, {Key, Value, Children}}` tuples that `lists:sort` uses there.

use std::collections::BTreeSet;

/// One node: a revision key, its value and its children (sorted by key).
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct Node<K, V> {
    pub key: K,
    pub value: V,
    pub children: Vec<Node<K, V>>,
}

/// A tree of the forest: its root and the position (revision number) of that root.
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct Tree<K, V> {
    pub pos: u64,
    pub root: Node<K, V>,
}

/// The whole revision forest of a document, sorted.
pub type RevTree<K, V> = Vec<Tree<K, V>>;

/// A `(position, key)` pair naming one node.
pub type PosKey<K> = (u64, K);

/// A path from a node up to its tree's root: the position of the first node, and the nodes
/// from that one up to the root.
pub type KeyValuePath<K, V> = (u64, Vec<(K, V)>);

/// A leaf (or a requested node) with its value and the keys of its path up to the root.
pub type LeafPath<K, V> = (V, (u64, Vec<K>));

/// What a merge did to the tree.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum MergeResult {
    /// The path extended an existing leaf, or the tree was empty.
    NewLeaf,
    /// The path created a new branch: a conflict, or a disconnected tree.
    NewBranch,
    /// The path was already in the tree.
    InternalNode,
}

/// The values a tree holds, as `couch_key_tree:value_pref/2` sees them.
pub trait TreeValue: Clone + Ord {
    /// A full revision record (CouchDB: a `#leaf{}` or `#doc{}` tuple). Preferred when merging.
    fn is_available(&self) -> bool;
    /// The "missing" marker (CouchDB: `?REV_MISSING`, `[]`).
    fn is_missing(&self) -> bool;
}

/// `value_pref/2`: a full revision record over anything else, then anything over the missing
/// marker, else the first.
fn value_pref<V: TreeValue>(a: &V, b: &V) -> V {
    if !a.is_available() && (b.is_available() || a.is_missing()) {
        b.clone()
    } else {
        a.clone()
    }
}

impl<K, V> Node<K, V> {
    pub fn new(key: K, value: V, children: Vec<Node<K, V>>) -> Self {
        Node { key, value, children }
    }
    pub fn is_leaf(&self) -> bool {
        self.children.is_empty()
    }
}

impl<K, V> Tree<K, V> {
    pub fn new(pos: u64, root: Node<K, V>) -> Self {
        Tree { pos, root }
    }
}

/// Builds a single-path tree from a path given leaf first (`[{K, V}, ...]` in Erlang).
pub fn path_to_tree<K: Clone, V: Clone>(start: u64, path_leaf_first: &[(K, V)]) -> Tree<K, V> {
    let mut iter = path_leaf_first.iter();
    let (k, v) = iter.next().expect("path_to_tree: empty path");
    let mut node = Node::new(k.clone(), v.clone(), Vec::new());
    for (k, v) in iter {
        node = Node::new(k.clone(), v.clone(), vec![node]);
    }
    Tree::new(start, node)
}

// ---------------------------------------------------------------------------------------------
// merge
// ---------------------------------------------------------------------------------------------

/// Merges several paths into a tree (`multi_merge/2`).
pub fn multi_merge<K: Ord + Clone, V: TreeValue>(tree: &[Tree<K, V>], paths: &[Tree<K, V>]) -> RevTree<K, V> {
    let mut sorted = paths.to_vec();
    sorted.sort();
    let mut acc = tree.to_vec();
    for p in sorted {
        acc = merge(&acc, &p).0;
    }
    acc
}

/// Merges a path (a tree whose nodes have at most one child) into a tree (`merge/2`).
pub fn merge<K: Ord + Clone, V: TreeValue>(tree: &[Tree<K, V>], path: &Tree<K, V>) -> (RevTree<K, V>, MergeResult) {
    let (mut merged, result) = merge_tree(tree, path);
    merged.sort();
    (merged, result)
}

fn merge_tree<K: Ord + Clone, V: TreeValue>(tree: &[Tree<K, V>], ins: &Tree<K, V>) -> (RevTree<K, V>, MergeResult) {
    let mut acc: Vec<Tree<K, V>> = Vec::new();
    for (i, t) in tree.iter().enumerate() {
        let diff = t.pos as i128 - ins.pos as i128;
        if let Some((mut merged, result)) = merge_at(std::slice::from_ref(&t.root), diff, &ins.root) {
            debug_assert_eq!(merged.len(), 1);
            let root = merged.pop().expect("merge_at returns one root");
            let mut out: Vec<Tree<K, V>> = tree[i + 1..].to_vec();
            out.push(Tree::new(t.pos.min(ins.pos), root));
            out.extend(acc);
            return (out, result);
        }
        acc.push(t.clone());
    }
    let result = if tree.is_empty() {
        MergeResult::NewLeaf
    } else {
        MergeResult::NewBranch
    };
    let mut out = vec![ins.clone()];
    out.extend(acc);
    (out, result)
}

/// `merge_at/3`. `inode` is the single node of the insert list (Erlang `[INode]`).
fn merge_at<K: Ord + Clone, V: TreeValue>(
    nodes: &[Node<K, V>],
    pos: i128,
    inode: &Node<K, V>,
) -> Option<(Vec<Node<K, V>>, MergeResult)> {
    let first = nodes.first()?;
    if pos > 0 {
        // Discard from the insert path until the depths line up.
        if inode.children.len() != 1 {
            // Ran out of insert path (more than one child cannot happen for a path).
            return None;
        }
        let (merged, result) = merge_at(nodes, pos - 1, &inode.children[0])?;
        return Some((vec![Node::new(inode.key.clone(), inode.value.clone(), merged)], result));
    }
    if pos < 0 {
        // Discard from the tree: try the subtree, then the siblings.
        if let Some((merged, result)) = merge_at(&first.children, pos + 1, inode) {
            let mut out = vec![Node::new(first.key.clone(), first.value.clone(), merged)];
            out.extend_from_slice(&nodes[1..]);
            return Some((out, result));
        }
        let (merged, result) = merge_at(&nodes[1..], pos, inode)?;
        let mut out = vec![first.clone()];
        out.extend(merged);
        return Some((out, result));
    }
    match first.key.cmp(&inode.key) {
        std::cmp::Ordering::Equal => {
            let (merged, result) = merge_extend(&first.children, &inode.children);
            let mut out = vec![Node::new(
                first.key.clone(),
                value_pref(&first.value, &inode.value),
                merged,
            )];
            out.extend_from_slice(&nodes[1..]);
            Some((out, result))
        }
        std::cmp::Ordering::Greater => None,
        std::cmp::Ordering::Less => {
            let (merged, result) = merge_at(&nodes[1..], 0, inode)?;
            let mut out = vec![first.clone()];
            out.extend(merged);
            Some((out, result))
        }
    }
}

/// `merge_extend/2`. `b` has at most one node.
fn merge_extend<K: Ord + Clone, V: TreeValue>(a: &[Node<K, V>], b: &[Node<K, V>]) -> (Vec<Node<K, V>>, MergeResult) {
    if a.is_empty() && !b.is_empty() {
        return (b.to_vec(), MergeResult::NewLeaf);
    }
    let Some(nb) = b.first() else {
        return (a.to_vec(), MergeResult::InternalNode);
    };
    let na = &a[0];
    match na.key.cmp(&nb.key) {
        std::cmp::Ordering::Equal => {
            let (merged, result) = merge_extend(&na.children, &nb.children);
            let mut out = vec![Node::new(na.key.clone(), value_pref(&na.value, &nb.value), merged)];
            out.extend_from_slice(&a[1..]);
            (out, result)
        }
        std::cmp::Ordering::Greater => {
            let mut out = vec![nb.clone()];
            out.extend_from_slice(a);
            (out, MergeResult::NewBranch)
        }
        std::cmp::Ordering::Less => {
            let (merged, result0) = merge_extend(&a[1..], b);
            let result = if merged.len() == a.len() - 1 {
                result0
            } else {
                MergeResult::NewBranch
            };
            let mut out = vec![na.clone()];
            out.extend(merged);
            (out, result)
        }
    }
}

// ---------------------------------------------------------------------------------------------
// find_missing
// ---------------------------------------------------------------------------------------------

/// The keys of `search` that are not in the tree (`find_missing/2`).
pub fn find_missing<K: Ord + Clone, V>(tree: &[Tree<K, V>], search: &[PosKey<K>]) -> Vec<PosKey<K>> {
    let mut keys = search.to_vec();
    keys.sort();
    find_missing_sorted(tree, keys)
}

fn split_below<K>(keys: Vec<PosKey<K>>, pos: u64) -> (Vec<PosKey<K>>, Vec<PosKey<K>>) {
    let n = keys.iter().take_while(|k| k.0 < pos).count();
    let mut impossible = keys;
    let possible = impossible.split_off(n);
    (impossible, possible)
}

fn remove_first<K: PartialEq>(keys: &mut Vec<PosKey<K>>, pos: u64, key: &K) -> bool {
    if let Some(i) = keys.iter().position(|k| k.0 == pos && k.1 == *key) {
        keys.remove(i);
        true
    } else {
        false
    }
}

fn find_missing_sorted<K: Ord + Clone, V>(tree: &[Tree<K, V>], keys: Vec<PosKey<K>>) -> Vec<PosKey<K>> {
    if keys.is_empty() {
        return Vec::new();
    }
    let Some(t) = tree.first() else { return keys };
    let (mut impossible, possible) = split_below(keys, t.pos);
    let missing = find_missing_simple(t.pos, std::slice::from_ref(&t.root), possible);
    impossible.extend(missing);
    find_missing_sorted(&tree[1..], impossible)
}

fn find_missing_simple<K: Ord + Clone, V>(pos: u64, nodes: &[Node<K, V>], keys: Vec<PosKey<K>>) -> Vec<PosKey<K>> {
    if keys.is_empty() {
        return Vec::new();
    }
    let Some(n) = nodes.first() else { return keys };
    let (mut impossible, mut possible) = split_below(keys, pos);
    remove_first(&mut possible, pos, &n.key);
    let rest = find_missing_simple(pos + 1, &n.children, possible);
    impossible.extend(find_missing_simple(pos, &nodes[1..], rest));
    impossible
}

// ---------------------------------------------------------------------------------------------
// remove_leafs
// ---------------------------------------------------------------------------------------------

/// Removes the branches whose leaves are in `keys` (`remove_leafs/2`). Returns the new tree and
/// the keys that were removed.
pub fn remove_leafs<K: Ord + Clone, V: TreeValue>(
    tree: &[Tree<K, V>],
    keys: &[PosKey<K>],
) -> (RevTree<K, V>, Vec<PosKey<K>>) {
    let mut keys = keys.to_vec();
    let mut filtered = Vec::new();
    let mut removed = Vec::new();
    for (pos, path) in get_all_leafs_full(tree) {
        let leaf_key = &path[0].0;
        if remove_first(&mut keys, pos, leaf_key) {
            removed.push((pos, leaf_key.clone()));
        } else {
            filtered.push((pos, path));
        }
    }
    removed.reverse(); // the Erlang accumulator prepends
    let mut sorted: Vec<KeyValuePath<K, V>> = filtered
        .into_iter()
        .map(|(pos, path)| (pos + 1 - path.len() as u64, path))
        .collect();
    sorted.sort();
    let mut acc = Vec::new();
    for (start, path) in sorted {
        acc = merge(&acc, &path_to_tree(start, &path)).0;
    }
    (acc, removed)
}

// ---------------------------------------------------------------------------------------------
// leaves and paths
// ---------------------------------------------------------------------------------------------

fn with_head<T: Clone>(head: T, root_first: &[T]) -> Vec<T> {
    let mut v = Vec::with_capacity(root_first.len() + 1);
    v.push(head);
    v.extend(root_first.iter().rev().cloned());
    v
}

/// The leaves under the nodes named by `keys`, which may be leaves or inner nodes
/// (`get_key_leafs/2`). Returns the leaves found and the keys that were not.
pub fn get_key_leafs<K: Ord + Clone, V: Clone>(
    tree: &[Tree<K, V>],
    keys: &[PosKey<K>],
) -> (Vec<LeafPath<K, V>>, Vec<PosKey<K>>) {
    let mut acc: Vec<LeafPath<K, V>> = Vec::new();
    let mut keys = keys.to_vec();
    for t in tree {
        if keys.is_empty() {
            return (acc, Vec::new());
        }
        let (mut got, rest) = gkl_simple(t.pos, std::slice::from_ref(&t.root), keys, &mut Vec::new());
        got.extend(acc);
        acc = got;
        keys = rest;
    }
    (acc, keys)
}

fn gkl_simple<K: Ord + Clone, V: Clone>(
    pos: u64,
    nodes: &[Node<K, V>],
    mut keys: Vec<PosKey<K>>,
    path: &mut Vec<K>,
) -> (Vec<LeafPath<K, V>>, Vec<PosKey<K>>) {
    if keys.is_empty() {
        return (Vec::new(), Vec::new());
    }
    let Some(n) = nodes.first() else {
        return (Vec::new(), keys);
    };
    if remove_first(&mut keys, pos, &n.key) {
        let (mut got, keys3) = gkl_simple2(pos, std::slice::from_ref(n), keys, path);
        let (sib, keys4) = gkl_simple(pos, &nodes[1..], keys3, path);
        got.extend(sib);
        (got, keys4)
    } else {
        path.push(n.key.clone());
        let (mut got, keys2) = gkl_simple(pos + 1, &n.children, keys, path);
        path.pop();
        let (sib, keys3) = gkl_simple(pos, &nodes[1..], keys2, path);
        got.extend(sib);
        (got, keys3)
    }
}

fn gkl_simple2<K: Ord + Clone, V: Clone>(
    pos: u64,
    nodes: &[Node<K, V>],
    mut keys: Vec<PosKey<K>>,
    path: &mut Vec<K>,
) -> (Vec<LeafPath<K, V>>, Vec<PosKey<K>>) {
    let Some(n) = nodes.first() else {
        return (Vec::new(), keys);
    };
    remove_first(&mut keys, pos, &n.key);
    if n.is_leaf() {
        let leaf = (n.value.clone(), (pos, with_head(n.key.clone(), path)));
        let (sib, keys3) = gkl_simple2(pos, &nodes[1..], keys, path);
        let mut got = vec![leaf];
        got.extend(sib);
        (got, keys3)
    } else {
        path.push(n.key.clone());
        let (mut got, keys3) = gkl_simple2(pos + 1, &n.children, keys, path);
        path.pop();
        let (sib, keys4) = gkl_simple2(pos, &nodes[1..], keys3, path);
        got.extend(sib);
        (got, keys4)
    }
}

/// The value and path of each node named by `keys` (`get/2`).
pub fn get<K: Ord + Clone, V: Clone>(tree: &[Tree<K, V>], keys: &[PosKey<K>]) -> (Vec<LeafPath<K, V>>, Vec<PosKey<K>>) {
    let (paths, not_found) = get_full_key_paths(tree, keys);
    let results = paths
        .into_iter()
        .map(|(pos, path)| {
            let value = path[0].1.clone();
            (value, (pos, path.into_iter().map(|(k, _)| k).collect()))
        })
        .collect();
    (results, not_found)
}

/// The full `(key, value)` path of each node named by `keys` (`get_full_key_paths/2`).
pub fn get_full_key_paths<K: Ord + Clone, V: Clone>(
    tree: &[Tree<K, V>],
    keys: &[PosKey<K>],
) -> (Vec<KeyValuePath<K, V>>, Vec<PosKey<K>>) {
    let mut acc: Vec<KeyValuePath<K, V>> = Vec::new();
    let mut keys = keys.to_vec();
    for t in tree {
        if keys.is_empty() {
            return (acc, Vec::new());
        }
        let (mut got, rest) = gfkp(t.pos, std::slice::from_ref(&t.root), keys, &mut Vec::new());
        got.extend(acc);
        acc = got;
        keys = rest;
    }
    (acc, keys)
}

fn gfkp<K: Ord + Clone, V: Clone>(
    pos: u64,
    nodes: &[Node<K, V>],
    mut keys: Vec<PosKey<K>>,
    path: &mut Vec<(K, V)>,
) -> (Vec<KeyValuePath<K, V>>, Vec<PosKey<K>>) {
    if keys.is_empty() {
        return (Vec::new(), Vec::new());
    }
    let Some(n) = nodes.first() else {
        return (Vec::new(), keys);
    };
    let kv = (n.key.clone(), n.value.clone());
    let mut got = Vec::new();
    if remove_first(&mut keys, pos, &n.key) {
        got.push((pos, with_head(kv.clone(), path)));
    }
    path.push(kv);
    let (children, rest) = gfkp(pos + 1, &n.children, keys, path);
    path.pop();
    let (siblings, rest2) = gfkp(pos, &nodes[1..], rest, path);
    got.extend(children);
    got.extend(siblings);
    (got, rest2)
}

/// Every leaf with its full `(key, value)` path, leaf first (`get_all_leafs_full/1`).
pub fn get_all_leafs_full<K: Clone, V: Clone>(tree: &[Tree<K, V>]) -> Vec<KeyValuePath<K, V>> {
    let mut acc: Vec<KeyValuePath<K, V>> = Vec::new();
    for t in tree {
        let mut got = Vec::new();
        galf(t.pos, std::slice::from_ref(&t.root), &mut Vec::new(), &mut got);
        got.extend(acc);
        acc = got;
    }
    acc
}

fn galf<K: Clone, V: Clone>(pos: u64, nodes: &[Node<K, V>], path: &mut Vec<(K, V)>, out: &mut Vec<KeyValuePath<K, V>>) {
    for n in nodes {
        let kv = (n.key.clone(), n.value.clone());
        if n.is_leaf() {
            out.push((pos, with_head(kv, path)));
        } else {
            path.push(kv);
            galf(pos + 1, &n.children, path, out);
            path.pop();
        }
    }
}

/// Every leaf with its value and the keys of its path, leaf first (`get_all_leafs/1`).
pub fn get_all_leafs<K: Clone, V: Clone>(tree: &[Tree<K, V>]) -> Vec<LeafPath<K, V>> {
    let mut acc: Vec<LeafPath<K, V>> = Vec::new();
    for t in tree {
        let mut got = Vec::new();
        gal(t.pos, std::slice::from_ref(&t.root), &mut Vec::new(), &mut got);
        got.extend(acc);
        acc = got;
    }
    acc
}

fn gal<K: Clone, V: Clone>(pos: u64, nodes: &[Node<K, V>], path: &mut Vec<K>, out: &mut Vec<LeafPath<K, V>>) {
    for n in nodes {
        if n.is_leaf() {
            out.push((n.value.clone(), (pos, with_head(n.key.clone(), path))));
        } else {
            path.push(n.key.clone());
            gal(pos + 1, &n.children, path, out);
            path.pop();
        }
    }
}

/// Number of leaves (`count_leafs/1`).
pub fn count_leafs<K, V>(tree: &[Tree<K, V>]) -> usize {
    fn count<K, V>(n: &Node<K, V>) -> usize {
        if n.is_leaf() {
            1
        } else {
            n.children.iter().map(count).sum()
        }
    }
    tree.iter().map(|t| count(&t.root)).sum()
}

/// Folds over every node in pre-order (`fold/3`): `f(acc, pos, key, value, is_leaf)`.
pub fn fold<K, V, A>(tree: &[Tree<K, V>], init: A, mut f: impl FnMut(A, u64, &K, &V, bool) -> A) -> A {
    fn walk<K, V, A>(pos: u64, n: &Node<K, V>, acc: A, f: &mut impl FnMut(A, u64, &K, &V, bool) -> A) -> A {
        let mut acc = f(acc, pos, &n.key, &n.value, n.is_leaf());
        for c in &n.children {
            acc = walk(pos + 1, c, acc, f);
        }
        acc
    }
    let mut acc = init;
    for t in tree {
        acc = walk(t.pos, &t.root, acc, &mut f);
    }
    acc
}

/// Maps every value in pre-order (`map/2`, `mapfold/3` with captured state):
/// `f(pos, key, value, is_leaf)`.
pub fn map<K: Clone, V, W>(tree: &[Tree<K, V>], mut f: impl FnMut(u64, &K, &V, bool) -> W) -> RevTree<K, W> {
    fn walk<K: Clone, V, W>(pos: u64, n: &Node<K, V>, f: &mut impl FnMut(u64, &K, &V, bool) -> W) -> Node<K, W> {
        let value = f(pos, &n.key, &n.value, n.is_leaf());
        Node::new(
            n.key.clone(),
            value,
            n.children.iter().map(|c| walk(pos + 1, c, f)).collect(),
        )
    }
    tree.iter()
        .map(|t| Tree::new(t.pos, walk(t.pos, &t.root, &mut f)))
        .collect()
}

// ---------------------------------------------------------------------------------------------
// stem
// ---------------------------------------------------------------------------------------------

struct DupeKeys;

enum Stemmed<K, V> {
    Kept(i64, Node<K, V>, Vec<Tree<K, V>>),
    Dropped(i64, Vec<Tree<K, V>>),
}

/// Keeps at most `limit` revisions on each path from a leaf (`stem/2`). Nodes cut from the top
/// turn their children into new roots. `limit` must be at least 1.
pub fn stem<K: Ord + Clone, V: TreeValue>(tree: &[Tree<K, V>], limit: usize) -> RevTree<K, V> {
    assert!(limit >= 1, "stem: limit must be at least 1");
    match stem_trees(tree, limit) {
        Ok(t) => t,
        Err(DupeKeys) => repair_tree(tree, limit),
    }
}

fn stem_trees<K: Ord + Clone, V: TreeValue>(tree: &[Tree<K, V>], limit: usize) -> Result<RevTree<K, V>, DupeKeys> {
    let mut seen = BTreeSet::new();
    let mut out = Vec::new();
    for t in tree {
        match stem_node(t.pos, &t.root, limit as i64, &mut seen)? {
            Stemmed::Kept(_, node, branches) => {
                out.push(Tree::new(t.pos, node));
                out.extend(branches);
            }
            Stemmed::Dropped(_, branches) => out.extend(branches),
        }
    }
    out.sort();
    Ok(out)
}

fn stem_node<K: Ord + Clone, V: TreeValue>(
    depth: u64,
    node: &Node<K, V>,
    limit: i64,
    seen: &mut BTreeSet<K>,
) -> Result<Stemmed<K, V>, DupeKeys> {
    if !seen.insert(node.key.clone()) {
        return Err(DupeKeys);
    }
    if node.is_leaf() {
        return Ok(Stemmed::Kept(limit - 1, node.clone(), Vec::new()));
    }
    let mut limit_pos = -1i64;
    let mut kept = Vec::new();
    let mut branches = Vec::new();
    for c in &node.children {
        match stem_node(depth + 1, c, limit, seen)? {
            Stemmed::Kept(lp, child, nb) => {
                limit_pos = limit_pos.max(lp);
                kept.push(child);
                branches.extend(nb);
            }
            Stemmed::Dropped(lp, nb) => {
                limit_pos = limit_pos.max(lp);
                branches.extend(nb);
            }
        }
    }
    if limit_pos > 0 && !kept.is_empty() {
        Ok(Stemmed::Kept(
            limit_pos - 1,
            Node::new(node.key.clone(), node.value.clone(), kept),
            branches,
        ))
    } else if limit_pos == 0 && !kept.is_empty() {
        let mut nb: Vec<Tree<K, V>> = kept.into_iter().map(|c| Tree::new(depth + 1, c)).collect();
        nb.extend(branches);
        Ok(Stemmed::Dropped(-1, nb))
    } else {
        debug_assert!(limit_pos < 0 && kept.is_empty());
        Ok(Stemmed::Dropped(limit_pos - 1, branches))
    }
}

fn repair_tree<K: Ord + Clone, V: TreeValue>(tree: &[Tree<K, V>], limit: usize) -> RevTree<K, V> {
    // Duplicate keys can appear when a merge extends a branch that also covers a fragment that
    // came in earlier: merge every full path again, then stem; failing that, stem each leaf path.
    let collapsed = merge_paths(get_all_leafs_full(tree), None);
    match stem_trees(&collapsed, limit) {
        Ok(t) => t,
        Err(DupeKeys) => {
            let mut t = merge_paths(get_all_leafs_full(&collapsed), Some(limit));
            t.sort();
            t
        }
    }
}

fn merge_paths<K: Ord + Clone, V: TreeValue>(
    leaf_paths: Vec<KeyValuePath<K, V>>,
    limit: Option<usize>,
) -> RevTree<K, V> {
    let mut paths: Vec<KeyValuePath<K, V>> = leaf_paths
        .into_iter()
        .map(|(pos, mut path)| {
            if let Some(l) = limit {
                path.truncate(l);
            }
            (pos + 1 - path.len() as u64, path)
        })
        .collect();
    paths.sort();
    let mut acc = Vec::new();
    for (start, path) in paths {
        acc = merge(&acc, &path_to_tree(start, &path)).0;
    }
    acc
}
