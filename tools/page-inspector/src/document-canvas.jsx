import React, { useEffect, useRef, useState } from 'react';
import { Overlay } from './page-views.jsx';
import { layers as legacyLayers } from './inspector-shared';
import { semanticLayers, pdfRotation } from './semantic-view';
const layers = { ...legacyLayers, ...semanticLayers, ai: ['Osservazione AI', '#9333ea'] };
function SemanticOverlay({ data, overlays, enabled, selected, onSelect, onContextMenu, reconstruction = false }) {
  return <Overlay overlays={overlays} layers={layers} enabled={enabled} labels={false}
    selected={selected} isSelected={o => selected?.id === o.id && selected?.kind === o.kind}
    onInspect={onSelect} onContextMenu={onContextMenu} notes={[]} stats={data.diagnostic || {}} w={data.width} h={data.height} reconstruction={reconstruction} />;
}
export function PdfCanvas({ pdf, page, data, overlays, enabled, selected, onSelect, onContextMenu, allowOverlay, scale = 1.5 }) {
  const ref = useRef(null); const [error, setError] = useState(''), [rendered, setRendered] = useState(null);
  useEffect(() => {
    let live = true, task; setError(''); setRendered(null);
    if (!pdf) return;
    pdf.getPage(page).then(pg => {
      if (!live) return;
      const viewport = pg.getViewport({ scale, rotation: pdfRotation(pg, data) });
      const canvas = ref.current; canvas.width = viewport.width; canvas.height = viewport.height;
      task = pg.render({ canvasContext: canvas.getContext('2d'), viewport });
      return task.promise.then(() => { if (live) setRendered({ page, width: viewport.width, height: viewport.height }) });
    }).catch(e => { if (live && e.name !== 'RenderingCancelledException') setError(e.message) });
    return () => { live = false; task?.cancel() };
  }, [pdf, page, scale, data?.rotation_ccw]);
  const aligned = rendered?.page === page && data?.width && data?.height && Math.abs(rendered.width / rendered.height - data.width / data.height) < .015;
  return <>{error && <p>{error}</p>}<div className="semantic-pdf"><canvas ref={ref} style={{visibility: rendered?.page === page ? 'visible' : 'hidden'}} />{allowOverlay && aligned && <div className="semantic-pdf-overlay"><SemanticOverlay {...{ data, overlays, enabled, selected, onSelect, onContextMenu }} /></div>}</div>{allowOverlay && rendered && !aligned && <small>Overlay non disponibile: geometria incompatibile.</small>}</>;
}
export function Reconstruction({ data, overlays, enabled, selected, onSelect, onContextMenu }) {
  if (!data?.width || !data?.height) return <p>Coordinate non disponibili.</p>;
  return <div className="semantic-reconstruction"><SemanticOverlay {...{ data, overlays, enabled, selected, onSelect, onContextMenu }} reconstruction /></div>;
}
