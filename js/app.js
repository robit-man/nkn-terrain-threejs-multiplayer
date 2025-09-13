import * as THREE from 'three';
import { SceneManager } from './scene.js';
import { Sensors, GeoButton } from './sensors.js';
import { Input } from './input.js';
import { AudioEngine } from './audio.js';
import { TileManager } from './tiles.js';
import { ipLocate } from './geolocate.js';
import { Locomotion } from './locomotion.js';
import { Remotes } from './remotes.js';
import { Mesh } from './mesh.js';
import { ui } from './ui.js';
import { deg } from './utils.js';
import { AvatarFactory } from './avatars.js';
import { ChaseCam } from './chasecam.js';

class App {
  constructor() {
    if (location.protocol !== 'https:') {
      location.href = 'https:' + window.location.href.substring(location.protocol.length);
    }
    this.sceneMgr = new SceneManager();
    this.sensors = new Sensors();
    this.input = new Input(this.sceneMgr);

    this.audio = new AudioEngine(this.sceneMgr);
    this.hexGridMgr = new TileManager(this.sceneMgr.scene, 5, 50, this.audio);
    ipLocate();

    this.move = new Locomotion(this.sceneMgr, this.input, this.sensors.orient);
    this.clock = new THREE.Clock();

    this._uiTimer = setInterval(() => this._updateLocalPoseUI(), 200);

    // GLTF avatars
    this.avatarFactoryPromise = AvatarFactory.load();

    // Remotes
    this.remotes = new Remotes(
      this.sceneMgr,
      (x, z) => this.hexGridMgr.getHeightAt(x, z),
      this.avatarFactoryPromise
    );

    // Networking
    this.mesh = new Mesh(this);

    // Third-person chase cam (AFTER sceneMgr so camera is under dolly)
    this.chase = new ChaseCam(this.sceneMgr, () => this.move.eyeHeight());

    // Local avatar (third-person) — visible only when not fully FPV
    this.localAvatar = null;
    this.avatarFactoryPromise
      .then(factory => {
        this.localAvatar = factory.create();
        this.localAvatar.group.name = 'local-avatar';
        this.sceneMgr.remoteLayer.add(this.localAvatar.group);
      })
      .catch(() => {});

    // Accumulated camera pitch (radians); PointerLock writes deltas to dolly.x,
    // we add them here and then zero dolly.x so the model stays upright.
    this._pitch = 0;
    this._pitchMin = -Math.PI / 2 + 0.01;
    this._pitchMax =  Math.PI / 2 - 0.01;

    this.sceneMgr.renderer.setAnimationLoop(() => this._tick());
  }

  _updateLocalPoseUI() {
    const p = this.sceneMgr.dolly.position;
    const yaw = this.sceneMgr.dolly.rotation.y;
    const pitch = this._pitch;
    ui.lpPos.textContent = `${p.x.toFixed(2)}, ${p.y.toFixed(2)}, ${p.z.toFixed(2)}`;
    ui.lpEul.textContent = `${deg(yaw).toFixed(1)}/${deg(pitch).toFixed(1)}/0.0`;
    ui.lpSpd.textContent = `${this.move.speed().toFixed(2)} m/s`;
  }

  _tick() {
    const dt = this.clock.getDelta();
    const { dolly, camera, renderer } = this.sceneMgr;
    const xrOn = renderer.xr.isPresenting;

    // Read current look that PointerLock just wrote to the dolly
    // IMPORTANT: do this BEFORE we zero dolly.x
    const lookEul = new THREE.Euler().setFromQuaternion(dolly.quaternion, 'YXZ');
    const yawAbs   = lookEul.y;     // persistent yaw (body heading)
    const pitchDelta = lookEul.x;   // this frame's pitch delta (since last zero)

    // Accumulate camera pitch and clamp; then keep body upright
    if (!xrOn) {
      this._pitch = THREE.MathUtils.clamp(this._pitch + pitchDelta, this._pitchMin, this._pitchMax);
      dolly.rotation.set(0, yawAbs, 0);         // body yaw only (zero pitch/roll)
      camera.rotation.set(this._pitch, 0, 0);   // camera gets accumulated pitch
      camera.up.set(0, 1, 0);
      // After this, PointerLock will add the next pitch delta starting from 0 again.
    }

    const pos = dolly.position;
    const groundY = this.hexGridMgr.getHeightAt(pos.x, pos.z);
    this.hexGridMgr.update(pos);

    // Move rig (eye height & jump physics)
    this.move.update(dt, groundY, xrOn);

    // Clamp rig above ground + eye height
    const minY = groundY + this.move.eyeHeight();
    if (dolly.position.y < minY) {
      dolly.position.y = minY;
    }

    // Detect jump start this frame
    const jumpEvt = this.move.popJumpStarted();

    // Local avatar drive (+ jump)
    if (this.localAvatar) {
      if (jumpEvt) this.localAvatar.jump(); // local model hop

      // Model stays vertical — apply yaw-only to the avatar
      const yawOnly = new THREE.Quaternion().setFromEuler(
        new THREE.Euler(0, dolly.rotation.y, 0, 'YXZ')
      );

      this.localAvatar.setPosition(pos.x, groundY, pos.z);
      this.localAvatar.setQuaternion(yawOnly);
      this.localAvatar.setSpeed(this.move.speed());
      this.localAvatar.update(dt);

      // Hide in XR or true FPV
      this.localAvatar.group.visible = !(xrOn || this.chase.isFirstPerson());
    }

    // Remotes animate (their jump arcs continue between packets)
    this.remotes.tick(dt);

    // Camera boom controls ONLY the camera position (keeps FP eye height correct)
    this.chase.update(dt, xrOn);

    // Pose send: send yaw-only so peers keep bodies upright; include jump flag
    const actualY = groundY + this.move.eyeHeight();
    const qSend = new THREE.Quaternion().setFromEuler(new THREE.Euler(0, dolly.rotation.y, 0, 'YXZ'));
    this.mesh.sendPoseIfChanged(
      dolly.position,
      qSend,
      actualY,
      jumpEvt
    );

    renderer.render(this.sceneMgr.scene, camera);
  }
}

new GeoButton();
new App();
