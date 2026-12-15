from core.explorer.page_comparison import compare_layers, delivery_comparison


def layer(*times):
    return {'items': [{'kind':'semantic_event','pairing_status':'READY',
                       'detail':{'value':{'event_ts':t,'event_kind':'E'}}} for t in times]}


def test_page_comparison_detects_change_with_equal_count():
    assert compare_layers({'parsed':layer('2020-01-01 07:00'), 'effective':layer('2020-01-01 08:00')}) == {
        'parsed':1,'effective':1,'added':1,'removed':1}
    assert compare_layers({'parsed':None,'effective':layer()}) is None


def test_actual_delivery_reports_compared_by_file_and_lot(tmp_path):
    root = tmp_path/'LOT'/'artifacts'
    root.mkdir(parents=True)
    folder = tmp_path/'Consegna-v2'/'LOT'
    folder.mkdir(parents=True)
    (folder/'copertura_file.csv').write_text('lotto,id,eventi_parser,eventi,mezzanotte_filtrate\nLOT,f,2,3,1\n')
    (folder/'lacune_file.csv').write_text('lotto,id,pagine_da_rivedere\nLOT,f,"1, 3"\n')
    result = delivery_comparison(tmp_path,root,'f',2,parsed_total=2,effective_total=4,selected=True)
    assert result[0]['differences'] == ['effective_count','page_gap']
    assert result[0]['page_flagged'] is False
    assert delivery_comparison(tmp_path,root,'missing',2,parsed_total=2,effective_total=4,selected=True) == []
    (folder/'lacune_file.csv').write_text('lotto,id,pagine_errori\nLOT,f,2\n')
    result = delivery_comparison(tmp_path,root,'f',2,parsed_total=2,effective_total=3,selected=True)
    assert result[0]['page_flagged'] is None and not result[0]['differences']
