from __future__ import annotations

from hepflow.graph_text import Edge, Node, dot, mermaid

NODES: list[Node] = [("read.events", "read<br/>events"), ("stage.Cut-1", 'say "hi"')]
EDGES: list[Edge] = [("read.events", "stage.Cut-1", "stream -> stream")]


def test_mermaid_ids_are_sanitised_and_labels_escaped() -> None:
    assert mermaid(NODES, EDGES) == (
        "flowchart TD\n"
        '  read_events["read<br/>events"]\n'
        '  stage_Cut_1["say &quot;hi&quot;"]\n'
        "  read_events -->|stream -> stream| stage_Cut_1\n"
    )


def test_mermaid_edge_without_label_and_extra_lines() -> None:
    text = mermaid(NODES[:1], [("a", "b", None)], extra_lines=["  end"])

    assert text == 'flowchart TD\n  read_events["read<br/>events"]\n  a --> b\n  end\n'


def test_newline_in_a_mermaid_label_becomes_a_break() -> None:
    assert '["a<br/>b"]' in mermaid([("n", "a\nb")], [])


def test_dot_quotes_ids_and_labels() -> None:
    assert dot("g", NODES, EDGES) == (
        "digraph g {\n"
        '  "read.events" [label="read<br/>events"];\n'
        '  "stage.Cut-1" [label="say \\"hi\\""];\n'
        '  "read.events" -> "stage.Cut-1" [label="stream -> stream"];\n'
        "}\n"
    )


def test_dot_edge_without_label_and_quoted_id() -> None:
    assert dot("g", [('a"b', "x")], [('a"b', "c", None)]) == (
        'digraph g {\n  "a\\"b" [label="x"];\n  "a\\"b" -> "c";\n}\n'
    )
