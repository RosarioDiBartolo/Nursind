from core.semantic.parser_compatibility import _d9_target

def layout(tokens):
 words=[{'word_index':i,'text':t,'x0':i*12+1,'x1':i*12+11,'y0':1,'y1':10} for i,t in enumerate(tokens)]
 return dict(width=200,height=100,words=words,lines=[{'text':' '.join(tokens),'word_indices':list(range(len(tokens)))}])
def test_d9_selector_is_conservative_without_revisiting_only_d8_suffix():
 for tokens in (['06550'],['29600'],['07:','050'],['07',':050'],['00','006']):
  assert _d9_target(layout(tokens))
 assert not _d9_target(layout(['00']))
 assert not _d9_target(layout(['07:050']))  # only D8.5, unless new fragment evidence
 assert _d9_target({})  # missing geometry
