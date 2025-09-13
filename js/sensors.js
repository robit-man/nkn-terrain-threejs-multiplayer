// Sensors + Geo button
export class Sensors {
  constructor() {
    this.btn = document.getElementById('request');
    this.orient = { a: 0, b: 0, g: 0, ready: false };
    this.btn.addEventListener('click', () => this.enable(), { once: true });
  }
  async enable() {
    try {
      if (typeof DeviceOrientationEvent?.requestPermission === 'function') {
        await DeviceOrientationEvent.requestPermission();
      }
    } catch { /* ignore */ }
    window.addEventListener('deviceorientation', (e) => {
      if (e.alpha == null && e.beta == null && e.gamma == null) return;
      this.orient.a = e.alpha || 0; this.orient.b = e.beta || 0; this.orient.g = e.gamma || 0; this.orient.ready = true;
    }, true);
    this.btn.disabled = true;
  }
}

export class GeoButton {
  constructor() {
    this.btn = document.getElementById('geo');
    if (!('geolocation' in navigator)) { this.btn.style.display = 'none'; return; }
    this.btn.addEventListener('click', () => this.ask(), { once: true });
  }
  ask() {
    navigator.geolocation.getCurrentPosition(p => {
      document.dispatchEvent(new CustomEvent('gps-updated', { detail: { lat: p.coords.latitude, lon: p.coords.longitude } }));
    }, () => { }, { enableHighAccuracy: true });
  }
}
