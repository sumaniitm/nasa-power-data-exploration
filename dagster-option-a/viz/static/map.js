// MapLibre map: India outline + regions (phase 1), region selection (2a), and the states of
// the selected region (2b). Colours are set per feature via feature-state.
// The style is self-contained (a plain background + our GeoJSON): no basemap tiles,
// no glyphs, no API keys, no third-party requests.
import * as maplibregl from "./vendor/maplibre-gl/maplibre-gl.mjs";

const REGIONS = "areas";
const STATES = "states";
const NO_DATA = "#d3d8de";
const FIT = { padding: 28, duration: 600 };
const EMPTY = { type: "FeatureCollection", features: [] };

export async function createMap(container, geojson, { onHover, onLeave, onSelect } = {}) {
  const bboxes = Object.fromEntries(geojson.features.map((f) => [f.properties.area_key, f.properties.bbox]));
  const [w, s, e, n] = bboxes.india;

  const map = new maplibregl.Map({
    container,
    style: {
      version: 8,
      sources: {},
      layers: [{ id: "background", type: "background", paint: { "background-color": "#eef1f4" } }],
    },
    bounds: [[w, s], [e, n]],
    fitBoundsOptions: { padding: 24 },
    maxBounds: [[w - 15, s - 10], [e + 15, n + 10]],
    renderWorldCopies: false,
    dragRotate: false,
    pitchWithRotate: false,
    touchPitch: false,
    attributionControl: false,
  });
  map.touchZoomRotate.disableRotation();
  map.addControl(new maplibregl.NavigationControl({ showCompass: false }), "top-right");
  map.addControl(
    new maplibregl.AttributionControl({ compact: true, customAttribution: "NASA POWER · geoBoundaries" }),
    "bottom-right",
  );

  await new Promise((resolve) => map.once("load", resolve));

  const isRegion = ["==", ["get", "level"], "region"];
  const hovered = (on, off) => ["case", ["boolean", ["feature-state", "hover"], false], on, off];
  const chosen = (on, off) => ["case", ["boolean", ["feature-state", "selected"], false], on, off];

  map.addSource(REGIONS, { type: "geojson", data: geojson, promoteId: "area_key" });
  map.addSource(STATES, { type: "geojson", data: EMPTY, promoteId: "area_key" });

  // Order matters: region fills, state fills on top, then outlines, then hover/selection.
  map.addLayer({ id: "region-fill", type: "fill", source: REGIONS, filter: isRegion,
    paint: { "fill-color": ["coalesce", ["feature-state", "color"], NO_DATA], "fill-opacity": 0.95 } });
  map.addLayer({ id: "state-fill", type: "fill", source: STATES,
    paint: { "fill-color": ["coalesce", ["feature-state", "color"], NO_DATA], "fill-opacity": 0.95 } });
  map.addLayer({ id: "region-border", type: "line", source: REGIONS, filter: isRegion,
    paint: { "line-color": "#ffffff", "line-width": 1.2 } });
  map.addLayer({ id: "state-border", type: "line", source: STATES,
    paint: { "line-color": "#ffffff", "line-width": 0.8 } });
  map.addLayer({ id: "india-outline", type: "line", source: REGIONS, filter: ["==", ["get", "level"], "india"],
    paint: { "line-color": "#5b6470", "line-width": 1 } });
  map.addLayer({ id: "region-hover", type: "line", source: REGIONS, filter: isRegion,
    paint: { "line-color": "#1f2328", "line-width": 2, "line-opacity": hovered(0.9, 0) } });
  map.addLayer({ id: "state-hover", type: "line", source: STATES,
    paint: { "line-color": "#1f2328", "line-width": 1.6, "line-opacity": hovered(0.9, 0) } });
  map.addLayer({ id: "region-selected", type: "line", source: REGIONS, filter: isRegion,
    paint: { "line-color": "#1f2328", "line-width": 3, "line-opacity": chosen(1, 0) } });
  map.addLayer({ id: "state-selected", type: "line", source: STATES,
    paint: { "line-color": "#1f2328", "line-width": 2.6, "line-opacity": chosen(1, 0) } });

  // ---------------------------------------------------------------- hover
  let hover = null; // { source, key }
  const setHover = (source, key) => {
    if (hover && hover.source === source && hover.key === key) return;
    if (hover) map.setFeatureState({ source: hover.source, id: hover.key }, { hover: false });
    hover = key ? { source, key } : null;
    if (hover) map.setFeatureState({ source, id: key }, { hover: true });
  };

  const topFeature = (point) => {
    const [f] = map.queryRenderedFeatures(point, { layers: ["state-fill", "region-fill"] });
    if (!f) return null;
    return { kind: f.layer.id === "state-fill" ? "state" : "region", key: f.properties.area_key };
  };

  map.on("mousemove", (ev) => {
    const hit = topFeature(ev.point);
    map.getCanvas().style.cursor = hit ? "pointer" : "";
    if (!hit) { setHover(null, null); onLeave && onLeave(); return; }
    setHover(hit.kind === "state" ? STATES : REGIONS, hit.key);
    onHover && onHover(hit.kind, hit.key, ev.point);
  });
  map.getCanvas().addEventListener("mouseleave", () => { setHover(null, null); onLeave && onLeave(); });

  // Click a state or region to select it; click outside India to go back to all of India.
  map.on("click", (ev) => {
    const hit = topFeature(ev.point);
    onSelect && onSelect(hit ? hit.kind : null, hit ? hit.key : null);
  });

  // ---------------------------------------------------------------- selection
  let selRegion = null;
  let selState = null;
  let stateBboxes = {};

  return {
    map,
    /** colours: { area_key: "#rrggbb" | null } for the regions */
    setRegionColors(colours) {
      for (const [key, colour] of Object.entries(colours)) {
        map.setFeatureState({ source: REGIONS, id: key }, { color: colour || NO_DATA });
      }
    },
    /** The states to draw (one region's), or null to hide them. */
    setStates(fc) {
      setHover(null, null);
      selState = null;
      map.getSource(STATES).setData(fc || EMPTY);
      stateBboxes = Object.fromEntries((fc || EMPTY).features.map((f) => [f.properties.area_key, f.properties.bbox]));
    },
    /** colours: { area_key: "#rrggbb" | null } for the drawn states */
    setStateColors(colours) {
      for (const [key, colour] of Object.entries(colours)) {
        if (stateBboxes[key]) map.setFeatureState({ source: STATES, id: key }, { color: colour || NO_DATA });
      }
    },
    highlight(kind, key) { setHover(kind === "state" ? STATES : REGIONS, key); },
    /** Select a region and optionally one of its states; null region = all of India. */
    select(region, state, { animate = true } = {}) {
      if (selRegion) map.setFeatureState({ source: REGIONS, id: selRegion }, { selected: false });
      if (selState && stateBboxes[selState]) map.setFeatureState({ source: STATES, id: selState }, { selected: false });
      selRegion = region && bboxes[region] ? region : null;
      selState = state && stateBboxes[state] ? state : null;
      if (selRegion) map.setFeatureState({ source: REGIONS, id: selRegion }, { selected: true });
      if (selState) map.setFeatureState({ source: STATES, id: selState }, { selected: true });
      // Other regions fade when a region is chosen; other states fade a little when a state is.
      map.setPaintProperty("region-fill", "fill-opacity", selRegion ? chosen(0.95, 0.3) : 0.95);
      map.setPaintProperty("state-fill", "fill-opacity", selState ? chosen(0.98, 0.6) : 0.95);
      // A chosen state keeps its region in view: its neighbours stay clickable, and a tiny
      // UT (Chandigarh is ~10 km across) isn't blown up to fill the screen.
      const box = bboxes[selRegion || "india"];
      const [bw, bs, be, bn] = box;
      map.fitBounds([[bw, bs], [be, bn]], animate ? FIT : { ...FIT, duration: 0 });
    },
  };
}
