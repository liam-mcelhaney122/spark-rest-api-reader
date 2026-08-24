import httpx
import pytest

from spark_rest_api_reader.formats import BodyParser, parse_csv_text, parse_xml_text


def test_parse_csv_basic():
    rows = parse_csv_text("id,name\n1,alice\n2,bob\n")
    assert rows == [{"id": "1", "name": "alice"}, {"id": "2", "name": "bob"}]


def test_parse_csv_empty_cell_becomes_none():
    rows = parse_csv_text("id,name\n1,\n")
    assert rows == [{"id": "1", "name": None}]


def test_parse_csv_custom_delimiter():
    rows = parse_csv_text("id;name\n1;alice\n", delimiter=";")
    assert rows == [{"id": "1", "name": "alice"}]


def test_parse_csv_blank_body_is_zero_records():
    assert parse_csv_text("") == []
    assert parse_csv_text("   \n  ") == []


def test_parse_csv_extra_cells_are_dropped():
    rows = parse_csv_text("id,name\n1,alice,surprise\n")
    assert rows == [{"id": "1", "name": "alice"}]


def test_parse_xml_repeated_elements_become_list():
    body = parse_xml_text(
        "<response><items><item><id>1</id></item><item><id>2</id></item></items></response>"
    )
    assert body == {"items": {"item": [{"id": "1"}, {"id": "2"}]}}


def test_parse_xml_single_element_stays_scalar():
    body = parse_xml_text("<response><count>1</count></response>")
    assert body == {"count": "1"}


def test_parse_xml_attributes_get_prefix():
    body = parse_xml_text('<item id="7"><name>a</name></item>')
    assert body == {"_id": "7", "name": "a"}


def test_parse_xml_attribute_with_text_uses_value_key():
    body = parse_xml_text('<price currency="USD">9.99</price>')
    assert body == {"_currency": "USD", "_VALUE": "9.99"}


def test_parse_xml_custom_attribute_prefix():
    body = parse_xml_text('<item id="7"><name>a</name></item>', attribute_prefix="@")
    assert body == {"@id": "7", "name": "a"}


def test_parse_xml_empty_element_is_none():
    body = parse_xml_text("<item><name/></item>")
    assert body == {"name": None}


def test_parse_xml_invalid_raises_value_error():
    with pytest.raises(ValueError, match="not valid XML"):
        parse_xml_text("<unclosed>")


def test_body_parser_dispatches_by_format():
    json_resp = httpx.Response(200, json={"a": 1})
    assert BodyParser("json")(json_resp) == {"a": 1}

    csv_resp = httpx.Response(200, text="id\n1\n")
    assert BodyParser("csv")(csv_resp) == [{"id": "1"}]

    xml_resp = httpx.Response(200, text="<r><id>1</id></r>")
    assert BodyParser("xml")(xml_resp) == {"id": "1"}


def test_body_parser_is_picklable():
    import pickle

    parser = BodyParser("csv", csv_delimiter=";", xml_attribute_prefix="@")
    restored = pickle.loads(pickle.dumps(parser))
    assert restored.response_format == "csv"
    assert restored.csv_delimiter == ";"
    assert restored.xml_attribute_prefix == "@"
