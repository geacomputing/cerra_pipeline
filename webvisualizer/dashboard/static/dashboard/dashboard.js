const monitor = document.querySelector("#monitor");
let map;
let rectangle;
let domainKey;

function lambertCRS(properties) {
  const projection = proj4(`+proj=longlat +R=${properties.earth_radius_m}`, properties.proj4);
  const metersPerPixel = 32768;
  return L.extend({}, L.CRS.Earth, {
    code: "CERRA:LCC",
    R: properties.earth_radius_m,
    wrapLng: undefined,
    infinite: true,
    transformation: L.transformation(1 / metersPerPixel, 0, -1 / metersPerPixel, 0),
    scale: (zoom) => 2 ** zoom,
    zoom: (scale) => Math.log2(scale),
    projection: {
      project({lng, lat}) {
        return L.point(projection.forward([lng, lat]));
      },
      unproject({x, y}) {
        const [lng, lat] = projection.inverse([x, y]);
        return L.latLng(lat, lng);
      },
    },
  });
}

function fitOutline(outline) {
  const bounds = L.bounds(outline.getLatLngs()[0].map((point) => map.project(point, 0)));
  const available = map.getSize().subtract([56, 56]);
  const span = bounds.getSize();
  const scale = Math.min(available.x / span.x, available.y / span.y);
  const snap = map.options.zoomSnap;
  const zoom = Math.floor(map.getScaleZoom(scale, 0) / snap) * snap;
  map.setView(map.unproject(bounds.getCenter(), 0), zoom);
}

function outputOutline({south, west, north, east}) {
  const corners = [[south, west], [south, east], [north, east], [north, west]];
  return corners.flatMap(([lat, lng], index) => {
    const [nextLat, nextLng] = corners[(index + 1) % corners.length];
    return Array.from({length: 32}, (_, i) => [
      lat + (nextLat - lat) * i / 32,
      lng + (nextLng - lng) * i / 32,
    ]);
  });
}

async function loadBasemap() {
  try {
    const response = await fetch(document.querySelector("#map").dataset.basemap);
    if (!response.ok) throw new Error(`HTTP ${response.status}`);
    const countries = await response.json();
    L.geoJSON(countries, {
      pane: "countries",
      interactive: false,
      attribution: '<a href="https://www.naturalearthdata.com/">Natural Earth</a>',
      style: {
        color: "#70867b", weight: 0.7, smoothFactor: 0.35,
        fillColor: "#e9e9d8", fillOpacity: 1,
      },
    }).addTo(map);
  } catch {
    document.querySelector("#basemap-message").hidden = false;
  }
}

function updateMap() {
  const domain = JSON.parse(document.querySelector("#domain-config").textContent);
  const message = document.querySelector("#map-message");
  if (!domain || typeof domain.south !== "number") {
    message.textContent = "The processing domain is unavailable.";
    message.hidden = false;
    return;
  }
  document.querySelector("#latitude").textContent = `${domain.south}° to ${domain.north}°`;
  document.querySelector("#longitude").textContent = `${domain.west}° to ${domain.east}°`;
  document.querySelector("#resolution").textContent = `${domain.resolution_degrees}°`;
  document.querySelector("#crs").textContent = domain.target_crs;
  if (!window.L || !window.proj4) {
    message.textContent = "The map libraries could not be loaded.";
    message.hidden = false;
    return;
  }

  if (!map) {
    const nativeGrid = JSON.parse(document.querySelector("#native-grid").textContent);
    map = L.map("map", {
      crs: lambertCRS(nativeGrid.properties),
      scrollWheelZoom: false, preferCanvas: true, zoomSnap: 0.25, minZoom: 0, maxZoom: 12,
    });
    map.createPane("countries").style.zIndex = 350;
    const nativeRing = nativeGrid.geometry.coordinates[0].map(([lng, lat]) => [lat, lng]);
    const nativeOutline = L.polygon(nativeRing, {
      color: "#34599e", weight: 2, dashArray: "6 4", fill: false, interactive: false,
    }).addTo(map);
    const fitNative = document.querySelector("#fit-native");
    const fitOutput = document.querySelector("#fit-output");
    const showNative = () => fitOutline(nativeOutline);
    fitNative.addEventListener("click", showNative);
    fitOutput.addEventListener("click", () => fitOutline(rectangle));
    fitNative.disabled = false;
    fitOutput.disabled = false;
    showNative();
    loadBasemap();
    L.control.scale({imperial: false}).addTo(map);
    map.on("mousemove", ({latlng}) => {
      document.querySelector("#map-position").textContent =
        `${latlng.lat.toFixed(3)}°, ${latlng.lng.toFixed(3)}°`;
    });
  }

  const bounds = [[domain.south, domain.west], [domain.north, domain.east]];
  const key = JSON.stringify(bounds);
  if (key !== domainKey) {
    if (rectangle) rectangle.remove();
    rectangle = L.polygon(outputOutline(domain), {color: "#145b52", weight: 2, fillOpacity: 0.13}).addTo(map);
    domainKey = key;
  }
  message.hidden = true;
}

async function refresh() {
  const notice = document.querySelector("#refresh-error");
  try {
    const response = await fetch(monitor.dataset.url, {signal: AbortSignal.timeout(25000)});
    if (!response.ok) throw new Error(`HTTP ${response.status}`);
    const fragment = new DOMParser().parseFromString(await response.text(), "text/html");
    const progress = fragment.querySelector("#block-progress");
    const details = fragment.querySelector("#monitor-details");
    if (!progress || !details) throw new Error("Missing dashboard sections");
    const open = [...monitor.querySelectorAll("details[open]")].map((detail) => detail.id);
    document.querySelector("#block-progress").replaceWith(progress);
    monitor.replaceChildren(...details.childNodes);
    for (const id of open) {
      const detail = document.getElementById(id);
      if (detail) detail.open = true;
    }
    updateMap();
    notice.hidden = true;
  } catch {
    notice.textContent = "Refresh failed. Showing the last loaded data.";
    notice.hidden = false;
  }
}

updateMap();
setInterval(refresh, 30000);
