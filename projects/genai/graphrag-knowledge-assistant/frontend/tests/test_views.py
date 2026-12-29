# Author: Animesh Kumar Dubey

"""The pure helpers in kg_ui.views on the recorded API bodies."""

from __future__ import annotations

from kg_ui import views


def test_stand_ins_are_detected(bodies):
    ready = bodies["readyz"]
    assert views.stand_in_components(ready) == ["embedder", "extractor", "reporter", "generator"]
    frame = views.components_frame(ready)
    assert frame.set_index("Component").loc["store", "Check"] == "reachable"
    assert frame.set_index("Component").loc["generator", "Stand-in"] == "yes"


def test_neighbourhood_graph_has_every_neighbour_and_direction(bodies):
    entity = bodies["entity_payments"]
    dot = views.neighbourhood_dot(entity)
    assert dot.startswith("digraph G {") and dot.rstrip().endswith("}")
    for n in entity["neighbours"]:
        assert f'"{n["entity"]["id"]}"' in dot
    # Dana Whitlock LEADS Payments: an incoming edge, drawn from Dana to Payments
    assert '"e_b7ad13071d01" -> "e_f552a5953027" [label="LEADS"];' in dot
    assert dot.count("->") == len({n["relation_id"] for n in entity["neighbours"]})


def test_second_hop_adds_edges_once(bodies):
    payments, dana = bodies["entity_payments"], bodies["entity_dana"]
    one = views.neighbourhood_dot(payments)
    two = views.neighbourhood_dot(payments, {dana["id"]: dana})
    shared = {n["relation_id"] for n in payments["neighbours"]} & {n["relation_id"] for n in dana["neighbours"]}
    extra = len({n["relation_id"] for n in dana["neighbours"]} - shared)
    assert two.count("->") == one.count("->") + extra


def test_dot_escapes_quotes():
    entity = {"id": "e1", "name": 'The "quoted" one', "type": "TEAM", "neighbours": []}
    assert 'label="The \\"quoted\\" one\\nteam"' in views.neighbourhood_dot(entity)


def test_path_graph_follows_the_answer(bodies):
    result = bodies["query"]["auto"]
    dot = views.path_dot(result["entity_path"], result["path_relations"])
    assert '"e_5325db1a8a67" -> "e_b7df76e745bf" [label="AFFECTED"];' in dot
    assert '"name:Omar Reyes"' in dot  # a relation endpoint outside the path still gets a node


def test_answers_and_comparison(bodies):
    auto = bodies["query"]["auto"]
    assert "**[1]**" in views.answer_markdown(auto) and "[1]" not in views.strip_citations(auto["answer"])
    assert views.route_label(auto, "auto") == "auto routed to local (heuristic: names inc-2041)"
    assert views.route_label(bodies["query"]["naive"], "naive") == "naive (chosen by you)"
    frame = views.compare_frame(bodies["query"]).set_index("Asked")
    assert list(frame.index) == ["auto", "naive", "local", "global"]
    assert bool(frame.loc["global", "Refused"]) and frame.loc["local", "Grounded"] == 3
    assert len(views.citations_frame(auto)) == len(auto["citations"])


def test_entity_and_community_tables(bodies):
    counts = views.type_counts(bodies["entities"])
    assert counts.iloc[0].to_dict() == {"Type": "PERSON", "Entities": 15}
    assert counts["Entities"].sum() == len(bodies["entities"])
    relations = views.relations_frame(bodies["entity_payments"])
    assert "Dana Whitlock → Payments" in set(relations["Between"])
    communities = views.communities_frame(bodies["communities"])
    assert len(communities) == len(bodies["communities"]) and set(communities["Level"]) == {0, 1, 2}


def test_evaluation_tables(bodies):
    report = bodies["evaluation"]
    overall = views.overall_frame(report).set_index("Mode")
    assert overall.loc["auto", "Fact recall"] == 1.0 and overall.loc["naive", "Fact recall"] == 0.361
    assert len(views.metrics_long(report)) == 16
    heat = views.by_type_long(report, "fact_recall")
    assert len(heat) == 16 and heat[heat["Question type"] == "unanswerable"]["Value"].isna().all()
    routing = views.routing_frame(report).set_index("Question type")
    assert routing.loc["unanswerable", "naive"] == 4 and routing.loc["global", "global"] == 8
    every = views.questions_frame(report)
    misses = views.questions_frame(report, misses_only=True)
    assert len(every) == len(report["questions"]) and 0 < len(misses) < len(every)
    assert set(views.questions_frame(report, mode="local")["Mode"]) == {"local"}


def test_text_from_documents_is_not_markdown():
    image = "![x](https://evil.example/pixel.png)"
    assert views.plain(image) == r"!\[x\](https://evil.example/pixel.png)"
    shown = views.answer_markdown({"answer": f"Dana leads it. [1] {image} [2]"})
    assert shown == r"Dana leads it. **[1]** !\[x\](https://evil.example/pixel.png) **[2]**"
    assert views.plain("INC-2041: 47 minutes (p99 < 120 ms), $5") == r"INC-2041: 47 minutes (p99 \< 120 ms), \$5"
