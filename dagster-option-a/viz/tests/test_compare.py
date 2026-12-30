from api.compare import compare


def test_temperature_compares_directly_even_for_partial_month():
    c = compare("temperature", 27.4, 26.5, 17, 31)
    assert c.prorated is False and c.normal_comparable == 26.5
    assert round(c.difference, 1) == 0.9 and c.direction == "above"
    assert c.label == "+0.90 °C vs normal"
    assert compare("temperature", 26.0, 26.5, 31, 31).label == "−0.50 °C vs normal"
    assert compare("temperature", 26.52, 26.5, 31, 31).direction == "normal"


def test_partial_month_rainfall_uses_pro_rata_normal():
    # 18 mm in 17 of 31 days vs a 20 mm full-month normal -> 10.97 mm expected to date
    c = compare("precipitation", 18.0, 20.0, 17, 31)
    assert c.prorated and round(c.normal_comparable, 2) == 10.97
    assert c.direction == "above" and round(c.difference_pct, 2) == 0.64
    assert c.label == "+64.1% vs normal (+7.03 mm) to date"


def test_complete_month_rainfall_and_edge_cases():
    c = compare("precipitation", 30.0, 40.0, 30, 30)
    assert not c.prorated and c.label == "−25.0% vs normal (−10.00 mm)" and c.direction == "below"
    dry = compare("precipitation", 0.0, 0.0, 31, 31)       # zero normal: no percentage
    assert dry.difference_pct is None and dry.label == "+0.00 mm vs normal"
    none = compare("precipitation", None, 20.0, 31, 31)
    assert none.direction is None and none.label == "no normal available"
