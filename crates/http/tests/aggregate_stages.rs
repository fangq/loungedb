//! `/{db}/_aggregate`: the stages beyond the first step (lookups, buckets, windows, ...),
//! named pipelines, explain, and `$search`.

use axum::body::Body;
use axum::http::Request;
use http_body_util::BodyExt;
use lounge_http::{router, Couch};
use serde_json::{json, Value};
use tower::ServiceExt;

async fn call(app: &axum::Router, method: &str, path: &str, body: Option<Value>) -> (u16, Value) {
    let req = Request::builder()
        .method(method)
        .uri(path)
        .header("content-type", "application/json")
        .body(body.map_or(Body::empty(), |v| Body::from(v.to_string())))
        .unwrap();
    let resp = app.clone().oneshot(req).await.unwrap();
    let s = resp.status().as_u16();
    let b = resp.into_body().collect().await.unwrap().to_bytes();
    (s, serde_json::from_slice(&b).unwrap_or(Value::Null))
}

async fn setup() -> axum::Router {
    let app = router(Couch::in_memory());
    call(&app, "PUT", "/studies", None).await;
    call(&app, "PUT", "/people", None).await;
    let studies = json!({"docs": [
        {"_id": "s1", "title": "Balloon analog risk task", "lab": "poldrack", "subjects": 16, "year": 2012, "date": "2012-03-04", "tags": ["risk", "fmri"]},
        {"_id": "s2", "title": "Working memory in children", "lab": "kahana", "subjects": 30, "year": 2018, "date": "2018-07-01", "tags": ["memory"]},
        {"_id": "s3", "title": "Rhyme judgment", "lab": "poldrack", "subjects": 13, "year": 2015, "date": "2015-01-20", "tags": ["language", "fmri"]},
        {"_id": "s4", "title": "Memory and reward", "lab": "kahana", "subjects": 52, "year": 2021, "date": "2021-11-30", "tags": ["memory", "reward"]},
        {"_id": "s5", "title": "Resting state", "lab": "smith", "subjects": null, "year": 2021, "date": "2021-05-05", "tags": []}
    ]});
    call(&app, "POST", "/studies/_bulk_docs", Some(studies)).await;
    let people = json!({"docs": [
        {"_id": "poldrack", "name": "Russell Poldrack", "mentor": null},
        {"_id": "kahana", "name": "Michael Kahana", "mentor": "poldrack"},
        {"_id": "student", "name": "A Student", "mentor": "kahana"}
    ]});
    call(&app, "POST", "/people/_bulk_docs", Some(people)).await;
    app
}

async fn agg(app: &axum::Router, pipeline: Value) -> Value {
    let (s, v) = call(app, "POST", "/studies/_aggregate", Some(json!({"pipeline": pipeline}))).await;
    assert_eq!(s, 200, "{v}");
    v["docs"].clone()
}

#[tokio::test]
async fn lookups_and_unions() {
    let app = setup().await;
    // equality join on another database
    let d = agg(
        &app,
        json!([
            {"$match": {"_id": "s2"}},
            {"$lookup": {"from": "people", "localField": "lab", "foreignField": "_id", "as": "pi"}},
            {"$project": {"_id": 1, "pi_name": {"$first": "$pi.name"}}}
        ]),
    )
    .await;
    assert_eq!(d, json!([{"_id": "s2", "pi_name": "Michael Kahana"}]));
    // let and a pipeline with $expr
    let d = agg(
        &app,
        json!([
            {"$match": {"lab": "poldrack"}},
            {"$lookup": {"from": "people", "let": {"lab": "$lab"},
                         "pipeline": [{"$match": {"$expr": {"$eq": ["$mentor", "$$lab"]}}}, {"$project": {"name": 1, "_id": 0}}],
                         "as": "mentees"}},
            {"$project": {"_id": 1, "mentees": 1}},
            {"$sort": {"_id": 1}}
        ]),
    )
    .await;
    assert_eq!(d[0], json!({"_id": "s1", "mentees": [{"name": "Michael Kahana"}]}));
    // a chain of mentors
    let d = agg(
        &app,
        json!([
            {"$match": {"_id": "s2"}},
            {"$graphLookup": {"from": "people", "startWith": "$lab", "connectFromField": "mentor",
                              "connectToField": "_id", "as": "lineage", "depthField": "depth"}},
            {"$project": {"lineage": {"$map": {"input": "$lineage", "in": {"id": "$$this._id", "d": "$$this.depth"}}}}}
        ]),
    )
    .await;
    assert_eq!(
        d[0]["lineage"],
        json!([{"id": "kahana", "d": 0}, {"id": "poldrack", "d": 1}])
    );
    let d = agg(
        &app,
        json!([{"$unionWith": {"coll": "people", "pipeline": [{"$match": {"mentor": null}}]}}, {"$count": "n"}]),
    )
    .await;
    assert_eq!(d, json!([{"n": 6}]));
}

#[tokio::test]
async fn buckets_windows_and_more() {
    let app = setup().await;
    let d = agg(
        &app,
        json!([
            {"$bucket": {"groupBy": "$subjects", "boundaries": [0, 20, 40], "default": "other",
                         "output": {"n": {"$sum": 1}, "ids": {"$push": "$_id"}}}}
        ]),
    )
    .await;
    assert_eq!(
        d,
        json!([
            {"_id": 0, "n": 2, "ids": ["s1", "s3"]},
            {"_id": 20, "n": 1, "ids": ["s2"]},
            {"_id": "other", "n": 2, "ids": ["s4", "s5"]}
        ])
    );
    let d = agg(
        &app,
        json!([{"$match": {"subjects": {"$gt": 0}}}, {"$bucketAuto": {"groupBy": "$subjects", "buckets": 2}}]),
    )
    .await;
    assert_eq!(d.as_array().unwrap().len(), 2);
    assert_eq!(d[0]["count"], 2);
    // a running total and ranks per lab
    let d = agg(
        &app,
        json!([
            {"$match": {"subjects": {"$gt": 0}}},
            {"$setWindowFields": {"partitionBy": "$lab", "sortBy": {"year": 1},
                "output": {"running": {"$sum": "$subjects", "window": {"documents": ["unbounded", "current"]}},
                           "rank": {"$rank": {}}, "prev": {"$shift": {"output": "$_id", "by": -1, "default": null}}}}},
            {"$project": {"lab": 1, "running": 1, "rank": 1, "prev": 1}},
            {"$sort": {"lab": 1, "rank": 1}}
        ]),
    )
    .await;
    assert_eq!(
        d[0],
        json!({"_id": "s2", "lab": "kahana", "running": 30, "rank": 1, "prev": null})
    );
    assert_eq!(
        d[1],
        json!({"_id": "s4", "lab": "kahana", "running": 82, "rank": 2, "prev": "s2"})
    );
    // accumulators: percentiles, standard deviation, top
    let d = agg(
        &app,
        json!([
            {"$match": {"subjects": {"$gt": 0}}},
            {"$group": {"_id": null, "median": {"$median": {"input": "$subjects", "method": "approximate"}},
                        "p": {"$percentile": {"input": "$subjects", "p": [0.25, 1.0], "method": "approximate"}},
                        "biggest": {"$top": {"sortBy": {"subjects": -1}, "output": "$_id"}},
                        "two": {"$bottomN": {"n": 2, "sortBy": {"subjects": -1}, "output": "$_id"}},
                        "labs": {"$addToSet": "$lab"}}}
        ]),
    )
    .await;
    assert_eq!(d[0]["median"], 16.0);
    assert_eq!(d[0]["p"], json!([13.0, 52.0]));
    assert_eq!(d[0]["biggest"], "s4");
    assert_eq!(d[0]["two"], json!(["s3", "s1"]));
    // dates, $replaceWith, $redact, $fill, $documents
    let d = agg(
        &app,
        json!([
            {"$match": {"_id": "s1"}},
            {"$replaceWith": {"id": "$_id", "month": {"$month": "$date"}, "later": {"$dateAdd": {"startDate": "$date", "unit": "day", "amount": 30}}}}
        ]),
    )
    .await;
    assert_eq!(
        d,
        json!([{"id": "s1", "month": 3, "later": "2012-04-03T00:00:00.000Z"}])
    );
    let d = agg(
        &app,
        json!([
            {"$documents": [{"t": 1, "v": 10}, {"t": 2, "v": null}, {"t": 3, "v": 30}]},
            {"$fill": {"sortBy": {"t": 1}, "output": {"v": {"method": "linear"}}}}
        ]),
    )
    .await;
    assert_eq!(d[1]["v"], 20.0);
    let d = agg(
        &app,
        json!([
            {"$documents": [{"level": "open", "a": {"level": "secret", "x": 1}, "b": {"level": "open", "y": 2}}]},
            {"$redact": {"$cond": [{"$eq": ["$level", "secret"]}, "$$PRUNE", "$$DESCEND"]}}
        ]),
    )
    .await;
    assert_eq!(d, json!([{"level": "open", "b": {"level": "open", "y": 2}}]));
    // $sort then $limit keeps only the best
    let d = agg(
        &app,
        json!([{"$sort": {"subjects": -1}}, {"$limit": 2}, {"$project": {"_id": 1}}]),
    )
    .await;
    assert_eq!(d, json!([{"_id": "s4"}, {"_id": "s2"}]));
    let d = agg(&app, json!([{"$sample": {"size": 3}}, {"$count": "n"}])).await;
    assert_eq!(d, json!([{"n": 3}]));
}

#[tokio::test]
async fn named_and_explained() {
    let app = setup().await;
    let (s, _) = call(
        &app,
        "PUT",
        "/studies/_design/reports",
        Some(json!({"aggregations": {"by_lab": {
            "pipeline": [{"$match": {"$expr": {"$gte": ["$year", "$$since"]}}}, {"$sortByCount": "$lab"}],
            "vars": {"since": 2000}
        }}})),
    )
    .await;
    assert_eq!(s, 201);
    let (s, v) = call(&app, "GET", "/studies/_design/reports/_aggregate/by_lab", None).await;
    assert_eq!(s, 200, "{v}");
    assert_eq!(v["docs"][0]["count"], 2);
    let (_, v) = call(
        &app,
        "POST",
        "/studies/_design/reports/_aggregate/by_lab",
        Some(json!({"vars": {"since": 2020}})),
    )
    .await;
    assert_eq!(
        v["docs"],
        json!([{"_id": "kahana", "count": 1}, {"_id": "smith", "count": 1}])
    );
    let (s, _) = call(&app, "GET", "/studies/_design/reports/_aggregate/missing", None).await;
    assert_eq!(s, 404);
    // explain: the _find plan and the fields read
    let (s, v) = call(
        &app,
        "POST",
        "/studies/_aggregate/_explain",
        Some(json!({"pipeline": [{"$match": {"lab": "kahana"}}, {"$match": {"year": {"$gt": 2000}}}, {"$group": {"_id": "$lab", "n": {"$sum": "$subjects"}}}]})),
    )
    .await;
    assert_eq!(s, 200, "{v}");
    assert_eq!(v["input"], "_find");
    assert_eq!(
        v["selector"],
        json!({"$and": [{"lab": "kahana"}, {"year": {"$gt": 2000}}]})
    );
    assert_eq!(v["fields_read"], json!(["_id", "lab", "subjects"]));
    assert_eq!(v["stages"], json!(["$group"]));
}

#[tokio::test]
async fn search_stages() {
    let app = setup().await;
    let (s, _) = call(
        &app,
        "PUT",
        "/studies/_design/s",
        Some(json!({"indexes": {"t": {"index": "function(d) { index('default', d.title); index('title', d.title, {store: true}); index('lab', d.lab, {facet: true}); if (typeof d.subjects === 'number') index('subjects', d.subjects); }"}}})),
    )
    .await;
    assert_eq!(s, 201);
    let d = agg(
        &app,
        json!([
            {"$search": {"index": "s/t", "text": {"query": "memory", "path": {"wildcard": "*"}}}},
            {"$project": {"_id": 1, "score": {"$meta": "searchScore"}}}
        ]),
    )
    .await;
    let ids: Vec<&str> = d
        .as_array()
        .unwrap()
        .iter()
        .map(|x| x["_id"].as_str().unwrap())
        .collect();
    let mut sorted = ids.clone();
    sorted.sort();
    assert_eq!(sorted, ["s2", "s4"]);
    assert!(d[0]["score"].as_f64().unwrap() > 0.0);
    let d = agg(
        &app,
        json!([
            {"$search": {"index": "t", "compound": {
                "must": [{"range": {"path": "subjects", "gte": 14}}],
                "mustNot": [{"equals": {"path": "lab", "value": "kahana"}}]}}},
            {"$project": {"_id": 1}}
        ]),
    )
    .await;
    assert_eq!(d, json!([{"_id": "s1"}]));
    let d = agg(
        &app,
        json!([{"$searchMeta": {"index": "s/t", "facet": {
            "operator": {"range": {"path": "subjects", "gte": 0}},
            "facets": {"labs": {"type": "string", "path": "lab"},
                       "size": {"type": "number", "path": "subjects", "boundaries": [0, 20, 100]}}}}}]),
    )
    .await;
    assert_eq!(d[0]["count"]["total"], 4);
    assert_eq!(
        d[0]["facet"]["labs"]["buckets"][0],
        json!({"_id": "kahana", "count": 2})
    );
    assert_eq!(
        d[0]["facet"]["size"]["buckets"],
        json!([{"_id": 0, "count": 2}, {"_id": 20, "count": 2}])
    );
    // a Mango text index, by document fields
    call(
        &app,
        "POST",
        "/studies/_index",
        Some(json!({"type": "text", "ddoc": "mt", "name": "all", "index": {}})),
    )
    .await;
    let d = agg(
        &app,
        json!([
            {"$search": {"index": "mt/all", "compound": {"must": [{"equals": {"path": "lab", "value": "poldrack"}}, {"range": {"path": "year", "gt": 2013}}]}}},
            {"$project": {"_id": 1}}
        ]),
    )
    .await;
    assert_eq!(d, json!([{"_id": "s3"}]));
}

#[tokio::test]
async fn view_search() {
    let app = setup().await;
    call(
        &app,
        "PUT",
        "/studies/_design/v",
        Some(json!({"views": {"titles": {"map": "function(d) { if (d.title) emit([d.lab, d.year], {title: d.title, n: d.subjects}); }"}}})),
    )
    .await;
    let (s, v) = call(&app, "GET", "/studies/_design/v/_view/titles/_search?q=memory", None).await;
    assert_eq!(s, 200, "{v}");
    let mut ids: Vec<&str> = v["rows"]
        .as_array()
        .unwrap()
        .iter()
        .map(|r| r["id"].as_str().unwrap())
        .collect();
    ids.sort();
    assert_eq!(ids, ["s2", "s4"]);
    assert_eq!(v["rows"][0]["key"][0], "kahana");
    // by key items and value fields
    let (_, v) = call(
        &app,
        "GET",
        "/studies/_design/v/_view/titles/_search?q=key.0:poldrack%20AND%20value.n:[14%20TO%20*]",
        None,
    )
    .await;
    assert_eq!(v["rows"].as_array().unwrap().len(), 1);
    assert_eq!(v["rows"][0]["value"]["title"], "Balloon analog risk task");
    // prefixes and wildcards are lowercased, as the analyzer does to the text
    for q in [
        "value.title:ballo*",
        "value.title:Ballo*",
        "value.title:BAL*",
        "value.title:B?lloon",
        "Ballo*",
    ] {
        let (s, v) = call(
            &app,
            "GET",
            &format!("/studies/_design/v/_view/titles/_search?q={q}"),
            None,
        )
        .await;
        assert_eq!(s, 200, "{v}");
        assert_eq!(v["total_rows"], 1, "{q}: {v}");
    }
    // $text in a view's _find
    let (s, v) = call(
        &app,
        "POST",
        "/studies/_design/v/_view/titles/_find",
        Some(json!({"selector": {"$text": "memory", "key": {"$gte": ["kahana", 2020]}}})),
    )
    .await;
    assert_eq!(s, 200, "{v}");
    assert_eq!(v["rows"].as_array().unwrap().len(), 1);
    assert_eq!(v["rows"][0]["id"], "s4");
    // a view's rows in a pipeline
    let d = agg(
        &app,
        json!([
            {"$search": {"view": "v/titles", "text": {"query": "fmri risk rhyme", "path": "value.title"}}},
            {"$group": {"_id": {"$arrayElemAt": ["$key", 0]}, "n": {"$sum": 1}}}
        ]),
    )
    .await;
    assert_eq!(d, json!([{"_id": "poldrack", "n": 2}]));
    // edits follow
    let (_, s3) = call(&app, "GET", "/studies/s3", None).await;
    let mut s3 = s3;
    s3["title"] = json!("Memory for rhymes");
    call(&app, "PUT", "/studies/s3", Some(s3)).await;
    let (_, v) = call(&app, "GET", "/studies/_design/v/_view/titles/_search?q=memory", None).await;
    assert_eq!(v["total_rows"], 3);
}

#[tokio::test]
async fn whole_documents_stream() {
    let app = setup().await;
    call(&app, "PUT", "/big", None).await;
    let docs: Vec<Value> = (0..300)
        .map(|i| json!({"_id": format!("d{i:03}"), "g": i % 3, "blob": "x".repeat(20_000)}))
        .collect();
    call(&app, "POST", "/big/_bulk_docs", Some(json!({"docs": docs}))).await;
    let (s, _) = call(
        &app,
        "PUT",
        "/_node/_local/_config/aggregate/max_memory",
        Some(json!("1000000")),
    )
    .await;
    assert_eq!(s, 200);
    // $$ROOT reads whole documents (6 MB); the $project (with a variable) shrinks each one as
    // it is read
    let body = json!({
        "pipeline": [
            {"$project": {"g": 1, "n": {"$add": [{"$size": {"$objectToArray": "$$ROOT"}}, "$$extra"]}}},
            {"$match": {"$expr": {"$gte": ["$n", 4]}}},
            {"$group": {"_id": "$g", "docs": {"$sum": 1}, "n": {"$max": "$n"}}},
            {"$sort": {"_id": 1}}
        ],
        "vars": {"extra": 1}
    });
    let (s, v) = call(&app, "POST", "/big/_aggregate", Some(body)).await;
    assert_eq!(s, 200, "{v}");
    assert_eq!(
        v["docs"],
        json!([{"_id": 0, "docs": 100, "n": 5}, {"_id": 1, "docs": 100, "n": 5}, {"_id": 2, "docs": 100, "n": 5}])
    );
    // whole documents kept: too much
    let body = json!({"pipeline": [
        {"$addFields": {"n": {"$size": {"$objectToArray": "$$ROOT"}}}},
        {"$group": {"_id": "$g", "all": {"$push": "$$ROOT"}}}
    ]});
    let (s, v) = call(&app, "POST", "/big/_aggregate", Some(body)).await;
    assert_eq!(s, 413, "{v}");
    assert_eq!(v["error"], "aggregate_too_large");
}
