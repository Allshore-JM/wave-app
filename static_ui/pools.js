/* Wave pools on the map (plan section 119).
 *
 * Data: /api/pools (wave_pools.py): our own hand-curated list of surf pools and deep-water standing waves, open or being
 * built (with the year they open). Asked once, when the layer is on and the map is at zoom 5 or closer (a failure is
 * asked again a minute later).
 * Drawing: a small wave in a white disc per venue (a curl for a surf pool, a hump for a standing wave; faded, with a
 * dashed rim, while it is being built), in every world copy in view, under the tide icons and the wind flags. Never
 * shown below zoom 5 (owner, 2026-11-29: zoom 6, then "a slightly wider zoom"). A forecast point, one of My points or
 * a live buoy matters more: a venue whose icon would cover or crowd one at this zoom is left out until the map is close
 * enough to part them (G87 P2-2, the tide icons' rule; opts.obstacles). A pool being built whose opening year has passed reads "being built".
 * A click or tap (or Enter / Space on the focused icon) opens a small popup: the venue's name, its machine(s), "Opening
 * <year>" while it is being built, "Members only" / "Private" where that applies, the address and a link to the venue's
 * own website (https only; opened in a new tab). Text only: every word goes in as text, never as HTML. A map tool that is
 * running takes the click instead. While icons are drawn the map credits OpenStreetMap (some positions come from it).
 *
 * window.AllshorePools = { create(map, opts), _internals }. Nothing touches the DOM at load (Node-testable).
 */
(function (root) {
  'use strict';

  var URL = '/api/pools';
  var MIN_ZOOM = 5;                 // a region in view (owner, 2026-11-29: one step wider than 6)
  var FAIL_RETRY_MS = 60000;
  var START_DELAY_MS = 1000;
  var VIEW_PAD = 0.25;              // world copies are judged on the view padded like the station markers' copies
  var Z_OFFSET = 250;               // under the tide icons (400 / 450) and the wind flags (300 / 350)
  var POP_CHROME = 64;              // the popup's own frame + the pan padding: it fits a 375-px phone
  var ICON = 18;
  var CLEAR_PX = 8, CLEAR_PX_COARSE = 12;   // the gap kept to a dot's edge (the tide icons' TIDE_CLEAR_PX)
  var FIELDS = ['id', 'name', 'lat', 'lon', 'kind', 'tech', 'status', 'opens', 'access', 'address', 'country', 'website'];
  var LINK_RE = /^https:\/\/[A-Za-z0-9.-]+\.[A-Za-z]{2,}(?:[\/?#][^\s<>"'\\]*)?$/;
  var MAX_TEXT = 300;
  // some venues' positions come from OpenStreetMap (the rest placed by eye on the imagery, or from Wikidata / the operator)
  var CREDIT = 'Wave pool positions in part <a href="https://www.openstreetmap.org/copyright" target="_blank" rel="noopener">© OpenStreetMap contributors</a>';

  // ---- pure helpers ----
  function worldOffsets(west, east) {
    // copy k covers (-180 + 360k, 180 + 360k); a copy that only touches the view's edge is left out
    var out = [], k0 = Math.floor((west - 180) / 360) + 1, k1 = Math.ceil((east + 180) / 360) - 1;
    for (var k = k0; k <= k1 && out.length < 4; k++) out.push(k * 360 + 0);   // never -0
    return out;
  }
  function text(v) { return typeof v === 'string' && v.length <= MAX_TEXT ? v : null; }
  function safeLink(u) { return typeof u === 'string' && u.length <= MAX_TEXT && LINK_RE.test(u) ? u : null; }

  // A checked answer -> [{id, name, lat, lon, kind, tech, status, opens, access, address, country, website}], or null.
  // A row that does not make sense is left out; the rest are kept.
  function takeAnswer(j, year) {
    if (!j || !Array.isArray(j.fields) || !Array.isArray(j.pools)) return null;
    var at = {};
    for (var i = 0; i < FIELDS.length; i++) {
      at[FIELDS[i]] = j.fields.indexOf(FIELDS[i]);
      if (at[FIELDS[i]] < 0) return null;
    }
    var out = [], seen = {};
    j.pools.forEach(function (row) {
      if (!Array.isArray(row)) return;
      var p = {};
      FIELDS.forEach(function (f) { p[f] = row[at[f]]; });
      if (typeof p.lat !== 'number' || typeof p.lon !== 'number') return;
      if (!text(p.id) || !text(p.name) || Object.prototype.hasOwnProperty.call(seen, p.id)) return;
      if (!(p.lat >= -85 && p.lat <= 85 && p.lon >= -180 && p.lon <= 180)) return;
      if (p.kind !== 'pool' && p.kind !== 'standing') return;
      if (p.status !== 'open' && p.status !== 'building') return;
      p.tech = Array.isArray(p.tech) ? p.tech.filter(text) : [];
      // a year already past reads "being built" (the server keeps the row whatever the day: G87 P1-1)
      p.opens = (p.status === 'building' && Number.isInteger(p.opens) && !(year && p.opens < year)) ? p.opens : null;
      p.access = (p.access === 'members' || p.access === 'private') ? p.access : 'public';
      p.address = text(p.address) || '';
      p.country = text(p.country) || '';
      p.website = safeLink(p.website);
      seen[p.id] = true;
      out.push(p);
    });
    return out;
  }

  function label(p) {
    return (p.kind === 'standing' ? 'Standing wave ' : 'Wave pool ') + p.name +
      (p.status === 'building' ? (p.opens ? ' (opening ' + p.opens + ')' : ' (being built)') : '');
  }
  function techText(p) {
    var t = p.tech.join(' + ');
    return p.kind === 'standing' ? (t ? t + ' (standing wave)' : 'Standing wave') : (t || 'Surf pool');
  }
  function statusText(p) {
    var parts = [];
    if (p.status === 'building') parts.push(p.opens ? 'Opening ' + p.opens : 'Being built');
    if (p.access === 'members') parts.push('Members only');
    else if (p.access === 'private') parts.push('Private, not open to the public');
    return parts.join(' · ');
  }
  function placeText(p) {
    if (!p.country) return p.address;
    if (!p.address) return p.country;
    var a = p.address.toLowerCase(), c = p.country.toLowerCase();
    return a.slice(-c.length) === c ? p.address : p.address + ', ' + p.country;
  }
  function iconClass(p) {
    return 'pool-icon' + (p.kind === 'standing' ? ' pool-icon-standing' : '') + (p.status === 'building' ? ' pool-icon-building' : '');
  }

  function el(doc, tag, cls, txt) {
    var e = doc.createElement(tag);
    if (cls) e.className = cls;
    if (txt != null) e.textContent = String(txt);
    return e;
  }
  // The popup's content for one venue, as text.
  function buildPopup(doc, p) {
    var box = el(doc, 'div', 'pool-pop');
    box.appendChild(el(doc, 'div', 'pool-pop-name', p.name));
    box.appendChild(el(doc, 'div', 'pool-pop-tech', techText(p)));
    var st = statusText(p);
    if (st) box.appendChild(el(doc, 'div', 'pool-pop-status', st));
    var place = placeText(p);
    if (place) box.appendChild(el(doc, 'div', 'pool-pop-addr', place));
    if (p.website) {
      var link = el(doc, 'a', 'pool-pop-link', 'Website \u2197');
      link.href = p.website;
      link.target = '_blank';
      link.rel = 'noopener';
      box.appendChild(link);
    }
    return box;
  }

  function create(map, opts) {
    opts = opts || {};
    var Lf = opts.L || root.L, doc = opts.document || root.document, layer = opts.layer;
    var fetchFn = opts.fetch || function (u, o) { return root.fetch(u, o); };
    var nowMs = opts.now || function () { return Date.now(); };
    var T = opts.timers || { set: function (f, ms) { return setTimeout(f, ms); }, clear: function (t) { clearTimeout(t); } };
    var onNote = opts.onNote || function () {};
    var obstacles = opts.obstacles || function () { return []; };
    var coarse = opts.coarse || function () { return false; };
    var tool = opts.tool || function () { return false; };
    var tip = opts.tip || null;
    var pools = null, started = false, fetching = false, failedAt = -Infinity, retryTimer = null;
    var note = '', drawnSig = '', drawn = 0, popup = null, popupId = null, creditOn = false;
    var icons = {};

    function iconFor(p) {
      var c = iconClass(p);
      if (!icons[c]) icons[c] = Lf.divIcon({ className: c, html: '', iconSize: [ICON, ICON], iconAnchor: [ICON / 2, ICON / 2] });
      return icons[c];
    }
    function layerOn() { return !!layer && map.hasLayer(layer); }
    function wanted() { return layerOn() && map.getZoom() >= MIN_ZOOM; }
    function setNote(t) { if (t !== note) { note = t; onNote(t); } }
    function credit(on) {
      if (on === creditOn || !map.attributionControl) return;
      creditOn = on;
      if (on) map.attributionControl.addAttribution(CREDIT); else map.attributionControl.removeAttribution(CREDIT);
    }
    function closePopup() {
      if (popup && map.closePopup) map.closePopup(popup);
      popup = null; popupId = null;
    }

    function load() {
      if (fetching || pools || nowMs() - failedAt < FAIL_RETRY_MS) return;
      fetching = true;
      setNote('loading\u2026');
      var done = function (list) {
        fetching = false;
        if (list) { pools = list; setNote(''); draw(true); return; }
        failedAt = nowMs();
        setNote(layerOn() ? 'unavailable' : '');           // never a note for a layer that is off (G87 P2-4)
        // the timer's own retry is never refused by the clock check (a coarse or stepped clock: G87 P2-5)
        if (!retryTimer) retryTimer = T.set(function () { retryTimer = null; failedAt = -Infinity; sync(); }, FAIL_RETRY_MS);
      };
      var p;
      try { p = fetchFn(URL, { headers: { Accept: 'application/json' } }); } catch (e) { done(null); return; }
      p.then(function (r) { return r && r.ok ? r.json() : null; })
        .then(function (j) { done(takeAnswer(j, new Date(nowMs()).getUTCFullYear())); }, function () { done(null); });
    }

    function openPopup(p, latlng) {
      var size = map.getSize ? map.getSize() : { x: 400, y: 400 };
      popup = Lf.popup({ className: 'pool-popup', maxWidth: Math.max(200, Math.min(300, size.x - POP_CHROME)),
                         autoPanPadding: [16, 16] })
        .setLatLng(latlng).setContent(buildPopup(doc, p)).openOn(map);
      popupId = p.id;
    }

    function marker(p, o) {
      var name = label(p), ll = [p.lat, p.lon + o];
      var m = Lf.marker(ll, { icon: iconFor(p), title: name, alt: name, keyboard: true, zIndexOffset: Z_OFFSET,
                              autoPanOnFocus: false });   // a focused icon never pans the map (G27 RC-3, G87 P2-3)
      if (tip && m.bindTooltip) m.bindTooltip(tip(name));
      m.on('click', function (e) {
        if (tool(e)) return;
        openPopup(p, m.getLatLng());
      });
      m.on('add', function () {
        var node = m.getElement && m.getElement();
        if (!node || !node.addEventListener || node.allshorePoolKeys) return;
        node.allshorePoolKeys = true;
        node.addEventListener('keydown', function (e) {
          if (e.key !== 'Enter' && e.key !== ' ' && e.key !== 'Spacebar') return;
          if (e.preventDefault) e.preventDefault();
          m.fire('click', { latlng: m.getLatLng(), originalEvent: e });
        });
      });
      return m;
    }

    function clear() {
      if (drawn) layer.clearLayers();
      drawn = 0;
      drawnSig = '';
      credit(false);
      closePopup();
    }

    function draw(force) {
      if (!wanted() || !pools) { if (drawn || popup) clear(); return; }
      var b = map.getBounds().pad(VIEW_PAD), west = b.getWest(), east = b.getEast(), south = b.getSouth(), north = b.getNorth();
      var offs = worldOffsets(west, east), vis = [];
      var z = map.getZoom(), obs = obstacles(z) || [], keep = ICON / 2 + (coarse() ? CLEAR_PX_COARSE : CLEAR_PX);
      pools.forEach(function (p) {
        if (p.lat < south || p.lat > north) return;
        offs.forEach(function (o) {
          var lon = p.lon + o;
          if (lon < west || lon > east) return;
          if (obs.length && map.project) {
            var q = map.project([p.lat, lon], z);
            for (var i = 0; i < obs.length; i++) {
              var d = obs[i], gap = keep + (Number(d.h) || 0);
              if (Math.abs(d.x - q.x) < gap && Math.abs(d.y - q.y) < gap && Math.hypot(d.x - q.x, d.y - q.y) < gap) return;
            }
          }
          vis.push([p, o]);
        });
      });
      var sig = vis.map(function (v) { return v[0].id + '@' + v[1]; }).join(',');
      if (!force && sig === drawnSig) return;
      layer.clearLayers();
      drawnSig = sig;
      drawn = vis.length;
      vis.forEach(function (v) { layer.addLayer(marker(v[0], v[1])); });
      credit(vis.length > 0);
      if (popupId && !vis.some(function (v) { return v[0].id === popupId; })) closePopup();
    }

    function sync() {
      if (!started) return;
      if (!layerOn()) { setNote(''); clear(); return; }
      if (wanted() && !pools) load();
      draw(false);
    }

    map.on('moveend zoomend', function () { sync(); });
    // any layer ticked or unticked: this one, or the dots this layer gives way to
    map.on('overlayadd overlayremove', function () { sync(); });
    var whenReady = opts.whenReady || function (start) {
      var go = function () { T.set(start, START_DELAY_MS); };
      if (doc.readyState === 'complete') go(); else if (root.addEventListener) root.addEventListener('load', go, { once: true });
    };
    whenReady(function () { started = true; sync(); });

    return {
      sync: sync, draw: draw, openPopup: openPopup,
      state: function () {
        return { started: started, fetching: fetching, note: note, drawn: drawn, pools: pools, popupId: popupId,
                 retry: !!retryTimer, credit: creditOn };
      }
    };
  }

  root.AllshorePools = {
    create: create,
    _internals: { URL: URL, CREDIT: CREDIT, MIN_ZOOM: MIN_ZOOM, CLEAR_PX: CLEAR_PX, CLEAR_PX_COARSE: CLEAR_PX_COARSE, ICON: ICON, FAIL_RETRY_MS: FAIL_RETRY_MS, Z_OFFSET: Z_OFFSET, FIELDS: FIELDS,
                  worldOffsets: worldOffsets, safeLink: safeLink, takeAnswer: takeAnswer, label: label, techText: techText,
                  statusText: statusText, placeText: placeText, iconClass: iconClass, buildPopup: buildPopup }
  };
})(typeof window !== 'undefined' ? window : this);
