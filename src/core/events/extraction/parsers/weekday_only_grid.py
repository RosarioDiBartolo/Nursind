"""Conservative full-calendar proof for physically missing numeric day labels.

The month and year must be literal in a monthly cartellino title and every
calendar row has its own observed weekday. This is inference from geometry,
not a printed day number. No filling partial or ambiguous monthly sequences.
"""
from calendar import monthrange
from datetime import date
import re
from statistics import median

_MONTHS = {name: i for i, name in enumerate(('gennaio','febbraio','marzo','aprile','maggio','giugno','luglio','agosto','settembre','ottobre','novembre','dicembre'),1)}
_TITLE = re.compile(r'\b('+'|'.join(_MONTHS)+r')\s+(20\d{2})\s*[,]?\s*\(?cartellino\s+(?:unico|orario)\b',re.I)
_MONTH_YEAR = re.compile(r'\b('+'|'.join(_MONTHS)+r')\s+(20\d{2})\b',re.I)
_DAY_LABEL = re.compile(r'^(?:gi)?orno$',re.I)
_FOOTER = re.compile(r'calcolo\s+effettuato',re.I)
_DAYS = ('lun','mar','mer','gio','ven','sab','dom')


def _centre(word):
    return (float(word['y0'])+float(word['y1']))/2


def prove(lines, *, diagnostics=None):
    """Return exact complete row proof or None. Never synthesize OCR words."""
    # Local import avoids cycle: column_geometry uses structural_rows.daily_header.
    from .column_geometry import inspect_header
    def deny(reason):
        if diagnostics is not None:
            diagnostics["hold_reason"] = reason
        return None
    try:
        lines=list(lines)
        titles=[(i,m) for i,line in enumerate(lines) if (m:=_TITLE.search(line.text))]
        if not titles:
            return deny("unique_literal_cartellino_month_title_missing")
        ti,m=titles[0]; year,month=int(m[2]),_MONTHS[m[1].lower()]
        header_candidates=[]
        for i,line in enumerate(lines):
            if i<=ti or not any(_DAY_LABEL.fullmatch(str(w['text']))for w in line.words):
                continue
            header=inspect_header(line)
            if header and header.geometry=='observed':
                punches=[c for c in header.columns if c[1] in ('E','U')]
                if len(punches)>=4 and len(punches)%2==0 and all(c[1]==('E' if j%2==0 else 'U') for j,c in enumerate(punches)):
                    header_candidates.append((i,line,header))
        if len(header_candidates)!=1:
            return deny("unique_observed_alternating_punch_header_missing")
        hi,header_line,header=header_candidates[0]
        heads=[w for w in header_line.words if _DAY_LABEL.fullmatch(str(w['text']))]
        if len(heads)!=1:
            return deny("unique_literal_day_lane_header_missing")
        dayhead=heads[0]
        # Bound the day cell by its observed neighbouring header. A number in
        # accounting/punch columns is not a printed day, even on an empty row.
        neighbours=[float(w['x0']) for w in header_line.words if float(w['x0'])>float(dayhead['x1'])]
        if not neighbours:
            return deny('day_lane_boundary_missing')
        lane_right=(float(dayhead['x1'])+min(neighbours))/2
        periods={(int(m[2]),_MONTHS[m[1].lower()]) for line in lines[:hi]
                 for m in _MONTH_YEAR.finditer(line.text)}
        if max(float(w['y1'])for w in lines[ti].words)>=float(dayhead['y0']):
            return deny('title_not_above_day_header')
        footers=[(i,line) for i,line in enumerate(lines) if i>hi and _FOOTER.search(line.text) and line.words]
        fi,footer=footers[0] if footers else (len(lines),None)
        first_punch=min(c[0]for c in header.columns if c[1] in ('E','U'))
        lane_rows=[(i,line,[w for w in line.words if float(w['x0'])<lane_right])
                   for i,line in enumerate(lines[hi+1:fi],hi+1)]
        lane_rows=[(i,line,words) for i,line,words in lane_rows if words]
        # An incomplete weekday-only table must not fall through to numeric
        # guesses elsewhere on the page. Explicit numeric date tables retain
        # their existing parsing path.
        weekday_only=(sum(any(str(w['text']).strip().lower() in _DAYS for w in words)
                          for _,_,words in lane_rows)>=3
                      and not any(re.search(r'\d',str(w['text'])) for _,_,words in lane_rows for w in words))
        if diagnostics is not None:
            diagnostics['weekday_only_candidate']=weekday_only
        if len(titles)!=1 or periods!={(year,month)}:
            return deny('conflicting_literal_month_periods')
        if len(footers)!=1:
            return deny('unique_literal_calculation_footer_missing')
        matched=[]
        for i,line,words in lane_rows:
            if any(re.search(r'\d',str(w['text'])) for w in words):
                return deny('explicit_day_number_present')
            if len(words)!=1 or str(words[0]['text']).strip().lower() not in _DAYS:
                return deny('weekday_not_unique_left_word')
            word=words[0]; weekday=str(word['text']).strip().lower()
            x=float(word['x0']); height=float(word['y1'])-float(word['y0'])
            if height<=0 or float(word['x1'])>=min(first_punch,lane_right):
                return deny('weekday_outside_day_lane')
            matched.append((i,weekday,x,_centre(word),height))
        days=monthrange(year,month)[1]
        if len(matched)!=days or any(weekday!=_DAYS[date(year,month,j).weekday()]for j,(_,weekday,*_) in enumerate(matched,1)):
            return deny("incomplete_or_nonunique_weekday_calendar")
        steps=[b[3]-a[3]for a,b in zip(matched,matched[1:])]; pitch=median(steps);height=median(x[4]for x in matched)
        if pitch<=0 or not all(.55*pitch<=step<=1.55*pitch for step in steps):
            return deny("irregular_calendar_row_pitch")
        if max(x[2]for x in matched)-min(x[2]for x in matched)>1.5*height:
            return deny("inconsistent_weekday_lane_alignment")
        if abs(median(x[2]for x in matched)-float(dayhead['x0']))>1.5*height:
            return deny('weekday_lane_not_under_day_header')
        if not .4*pitch<matched[0][3]-_centre(dayhead)<2*pitch:
            return deny("first_day_not_adjacent_to_header")
        if not 0<min(float(w['y0'])for w in footer.words)-matched[-1][3]<2*pitch:
            return deny('last_day_not_adjacent_to_footer')
        return {'year':year,'month':month,'rows':{i:date(year,month,j)for j,(i,*_)in enumerate(matched,1)},'pitch':pitch,'header_index':hi,'footer_index':fi}
    except (ValueError,TypeError,KeyError,IndexError):
        return deny("unusable_spatial_evidence")


def impact_layout(layout):
    """D9 exact compatible-page selector; malformed layout fails closed."""
    from .common import iter_preferred_lines
    if not isinstance(layout.get("lines"),list) or not isinstance(layout.get("words"),list):
        return True
    if any(not isinstance(x,dict) or not isinstance(x.get("text"),str) for x in layout["lines"]+layout["words"]):
        return True
    try:
        lines=iter_preferred_lines({"layout":{"pages":[layout]},"document":{}})
        return bool(prove(lines))
    except (ValueError,TypeError,KeyError):
        return True
