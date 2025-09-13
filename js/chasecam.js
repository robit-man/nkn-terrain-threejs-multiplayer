import * as THREE from 'three';

/**
 * Third-person chase cam that scroll-zooms into first-person.
 * - Camera is a CHILD of the dolly (player rig).
 * - We move the camera only in dolly LOCAL space; orientation is handled elsewhere.
 */
export class ChaseCam {
  constructor(sceneMgr, getEyeHeightFn) {
    this.sceneMgr = sceneMgr;
    this.getEyeHeight = getEyeHeightFn || (() => 1.6);

    this.targetBoom = 3.5;    // meters behind the head (local +Z)
    this.boom = 3.5;
    this.minBoom = 0.0;
    this.maxBoom = 6.0;
    this.FIRST_THRESHOLD = 0.12; // <= this → first person
    this.smooth = 12.0;

    // Wheel to zoom (scroll in ⇒ closer to FPV)
    window.addEventListener('wheel', (e) => {
      this.targetBoom = THREE.MathUtils.clamp(this.targetBoom + e.deltaY * 0.002, this.minBoom, this.maxBoom);
    }, { passive: true });
  }

  isFirstPerson() { return this.targetBoom <= this.FIRST_THRESHOLD; }

  update(dt, xrPresenting) {
    const cam = this.sceneMgr.camera;

    // Smooth boom
    this.boom += (this.targetBoom - this.boom) * Math.min(1, this.smooth * dt);

    if (xrPresenting) {
      // XR = pure FPV (HMD drives pose); keep rotation intact
      cam.position.set(0, 0, 0);
      return;
    }

    const eye = this.getEyeHeight();

    if (this.boom <= this.FIRST_THRESHOLD) {
      // First-person: at eyes; rotation handled by app (pitch) / dolly (yaw)
      cam.position.set(0, 0, 0);
    } else {
      // Third-person: behind player in local space
      const yOffset = 0.35; // slight shoulder cam angle
      const target = new THREE.Vector3(0, eye + yOffset, this.boom);
      cam.position.lerp(target, Math.min(1, this.smooth * dt));
    }
  }
}
