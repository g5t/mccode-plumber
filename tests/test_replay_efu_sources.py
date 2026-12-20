import json
from types import SimpleNamespace

from mccode_plumber.manage.replay import efu_sources, without_sources


def test_efu_sources_reads_topology_sources(tmp_path):
    cbm, caen = tmp_path / 'cbm.json', tmp_path / 'caen.json'
    cbm.write_text(json.dumps({'Topology': [{'Source': 'cbm1'}, {'Source': 'cbm2'}]}))
    caen.write_text(json.dumps({'Detector': 'bifrost'}))
    efus = [SimpleNamespace(config=cbm), SimpleNamespace(config=caen)]
    assert efu_sources(efus) == {'cbm1', 'cbm2'}
    assert efu_sources(None) == set()


def test_without_sources_drops_efu_filled_monitors():
    sources = {'beam': {'psc_monitor': 'cbm1', 'other': 'mcstas_mon'},
               'efu_only': {'normalization_monitor': 'cbm4'},
               'fallback': {}}
    assert without_sources(sources, {'cbm1', 'cbm4'}) == {
        'beam': {'other': 'mcstas_mon'}, 'fallback': {}}
    assert without_sources(sources, set()) == sources
