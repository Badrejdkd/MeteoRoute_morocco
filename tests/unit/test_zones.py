import pytest

from common.zones import ZoneFileError, load_zones, parse_zone_ids


def test_default_zone_file_keeps_the_five_pilot_zones():
    pilots = load_zones(pilot_only=True)
    assert [z.zone_id for z in pilots] == ["TNG", "CAS", "FES", "RAK", "AGA"]
    assert pilots[1].zone_name == "Casablanca"
    assert len(load_zones()) >= len(pilots)          # zones d'extension (pilot=false) autorisées


def test_filter_by_ids_is_case_insensitive():
    zones = load_zones(zone_ids=parse_zone_ids("cas, tng"))
    assert {z.zone_id for z in zones} == {"CAS", "TNG"}


def test_unknown_zone_is_rejected():
    with pytest.raises(ZoneFileError, match="inconnues"):
        load_zones(zone_ids=["XXX"])


@pytest.mark.parametrize("line, message", [
    ("CAS,Casa,-7.58,33.57", "hors de l'emprise"),      # lat/lon inversées
    ("C A S,Casa,33.57,-7.58", "zone_id invalide"),
    ("CAS,Casa,abc,-7.58", "non numériques"),
])
def test_invalid_rows(tmp_path, line, message):
    path = tmp_path / "zones.csv"
    path.write_text("zone_id,zone_name,latitude,longitude\n" + line + "\n", encoding="utf-8")
    with pytest.raises(ZoneFileError, match=message):
        load_zones(path)


def test_duplicate_zone(tmp_path):
    path = tmp_path / "zones.csv"
    path.write_text("zone_id,zone_name,latitude,longitude\nCAS,a,33.5,-7.5\nCAS,b,33.6,-7.6\n",
                    encoding="utf-8")
    with pytest.raises(ZoneFileError, match="double"):
        load_zones(path)
