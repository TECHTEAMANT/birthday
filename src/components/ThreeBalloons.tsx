import { useEffect, useRef } from "react";
import * as THREE from "three";

const colors = [0xf29aa8, 0xc4afe8, 0xf5c77f, 0xb8d9e4, 0xefb2c9, 0xf7d7a8, 0xe46f86, 0xd8b15a];
const TOP = 7.5;
const BOTTOM = -8.5;

type Cracker = {
  group: THREE.Group;
  bodyMat: THREE.MeshPhysicalMaterial;
  nextPop: number;
  phase: number;
  baseX: number;
  baseY: number;
};

type Particle = {
  mesh: THREE.Mesh;
  mat: THREE.MeshBasicMaterial;
  active: boolean;
  vx: number;
  vy: number;
  vz: number;
  age: number;
  life: number;
};

type Ring = { mesh: THREE.Mesh; mat: THREE.MeshBasicMaterial; age: number; life: number };

export default function ThreeBalloons({ restrained = false }: { restrained?: boolean }) {
  const host = useRef<HTMLDivElement>(null);

  useEffect(() => {
    if (!host.current) return;
    const element = host.current;
    const BALLOONS = restrained ? 6 : 16;
    const CONFETTI = restrained ? 28 : 140;
    const CRACKERS = restrained ? 2 : 7;
    const PARTICLES = restrained ? 48 : 180;
    const scene = new THREE.Scene();
    const camera = new THREE.PerspectiveCamera(42, window.innerWidth / window.innerHeight, 0.1, 100);
    camera.position.z = 14;
    const renderer = new THREE.WebGLRenderer({ alpha: true, antialias: true });
    renderer.setPixelRatio(Math.min(window.devicePixelRatio, 2));
    renderer.setSize(window.innerWidth, window.innerHeight);
    renderer.setClearColor(0x000000, 0);
    element.appendChild(renderer.domElement);

    scene.add(new THREE.AmbientLight(0xffffff, 1.6));
    const key = new THREE.PointLight(0xffd9df, 3, 30);
    key.position.set(-5, 7, 9);
    scene.add(key);
    const fill = new THREE.PointLight(0xcabaff, 2, 30);
    fill.position.set(6, -3, 6);
    scene.add(fill);

    const halfWidth = () => Math.tan((camera.fov * Math.PI) / 360) * camera.position.z * camera.aspect;

    const balloons = Array.from({ length: BALLOONS }, (_, i) => {
      const color = colors[i % colors.length] ?? 0xf29aa8;
      const group = new THREE.Group();
      const material = new THREE.MeshPhysicalMaterial({ color, roughness: 0.2, metalness: 0.05, clearcoat: 1, clearcoatRoughness: 0.12 });
      const body = new THREE.Mesh(new THREE.SphereGeometry(0.72, 32, 24), material);
      body.scale.set(0.84, 1.1, 0.84);
      group.add(body);
      const knot = new THREE.Mesh(new THREE.ConeGeometry(0.12, 0.22, 6), material);
      knot.position.y = -0.86;
      knot.rotation.z = Math.PI;
      group.add(knot);
      const pts = Array.from({ length: 12 }, (_, k) => new THREE.Vector3(Math.sin(k * 0.9) * 0.08, -0.95 - k * 0.24, 0));
      group.add(new THREE.Line(new THREE.BufferGeometry().setFromPoints(pts), new THREE.LineBasicMaterial({ color: 0xf6c6c5, transparent: true, opacity: 0.6 })));
      const scale = restrained ? 0.4 + Math.random() * 0.25 : 0.7 + Math.random() * 0.6;
      group.scale.setScalar(scale);
      group.position.set((Math.random() * 2 - 1) * halfWidth(), BOTTOM + Math.random() * (TOP - BOTTOM), -Math.random() * 4);
      scene.add(group);
      return { group, material, hue: Math.random(), phase: Math.random() * Math.PI * 2, rise: 0.55 + Math.random() * 0.6, sway: 0.4 + Math.random() * 0.5, baseX: group.position.x };
    });

    const confettiGeo = new THREE.PlaneGeometry(0.12, 0.22);
    const confetti = Array.from({ length: CONFETTI }, (_, i) => {
      const mesh = new THREE.Mesh(confettiGeo, new THREE.MeshBasicMaterial({ color: colors[i % colors.length] ?? 0xd8b15a, side: THREE.DoubleSide, transparent: true, opacity: 0.85 }));
      mesh.position.set((Math.random() * 2 - 1) * halfWidth(), BOTTOM + Math.random() * (TOP - BOTTOM), -Math.random() * 6);
      scene.add(mesh);
      return { mesh, hue: Math.random(), fall: 0.5 + Math.random() * 0.9, spin: 1 + Math.random() * 3, phase: Math.random() * 6 };
    });

    // Twinkling sparkles
    const starCount = restrained ? 20 : 90;
    const starPos = new Float32Array(starCount * 3);
    for (let i = 0; i < starCount; i++) { starPos[i * 3] = (Math.random() * 2 - 1) * halfWidth() * 1.1; starPos[i * 3 + 1] = BOTTOM + Math.random() * (TOP - BOTTOM); starPos[i * 3 + 2] = -2 - Math.random() * 6; }
    const starGeo = new THREE.BufferGeometry();
    starGeo.setAttribute("position", new THREE.BufferAttribute(starPos, 3));
    const starMat = new THREE.PointsMaterial({ color: 0xfff1c9, size: 0.12, transparent: true, opacity: 0.8, blending: THREE.AdditiveBlending, depthWrite: false });
    const stars = new THREE.Points(starGeo, starMat);
    scene.add(stars);

    // Curly ribbon streamers hanging from the top
    const streamerCount = restrained ? 3 : 10;
    const streamers = Array.from({ length: streamerCount }, (_, i) => {
      const pts = Array.from({ length: 40 }, (_, k) => new THREE.Vector3(Math.sin(k * 0.55) * 0.25, -k * 0.09, Math.cos(k * 0.55) * 0.25));
      const mat = new THREE.LineBasicMaterial({ color: colors[i % colors.length] ?? 0xd8b15a, transparent: true, opacity: 0.8 });
      const line = new THREE.Line(new THREE.BufferGeometry().setFromPoints(pts), mat);
      line.position.set(((i + 0.5) / streamerCount * 2 - 1) * halfWidth(), TOP - 0.6 + Math.random() * 0.4, -3);
      scene.add(line);
      return { line, mat, hue: i / 10, phase: Math.random() * 6 };
    });

    // Little firecrackers that dangle, sway and pop
    const crackers: Cracker[] = Array.from({ length: CRACKERS }, (_, i) => {
      const group = new THREE.Group();
      const bodyMat = new THREE.MeshPhysicalMaterial({ color: colors[i % colors.length] ?? 0xe46f86, roughness: 0.35, metalness: 0.2, clearcoat: 0.8 });
      const body = new THREE.Mesh(new THREE.CylinderGeometry(0.13, 0.13, 0.6, 12), bodyMat);
      group.add(body);
      const cap = new THREE.Mesh(new THREE.ConeGeometry(0.15, 0.16, 12), new THREE.MeshPhysicalMaterial({ color: 0xd8b15a, roughness: 0.3, metalness: 0.6 }));
      cap.position.y = 0.36;
      group.add(cap);
      const fuse = Array.from({ length: 6 }, (_, k) => new THREE.Vector3(Math.sin(k * 0.8) * 0.05, 0.44 + k * 0.09, 0));
      group.add(new THREE.Line(new THREE.BufferGeometry().setFromPoints(fuse), new THREE.LineBasicMaterial({ color: 0xfff1c9, transparent: true, opacity: 0.85 })));
      const baseX = ((i + 0.5) / CRACKERS * 2 - 1) * halfWidth() * 0.85;
      const baseY = BOTTOM + 2.5 + Math.random() * (TOP - BOTTOM - 4);
      group.position.set(baseX, baseY, -1 - Math.random() * 2);
      group.rotation.z = Math.random() * 0.6 - 0.3;
      scene.add(group);
      return { group, bodyMat, nextPop: performance.now() / 1000 + 1 + Math.random() * 3, phase: Math.random() * 6, baseX, baseY };
    });

    // Reusable burst particles + flash rings
    const particleGeo = new THREE.PlaneGeometry(0.1, 0.16);
    const particles: Particle[] = Array.from({ length: PARTICLES }, () => {
      const mat = new THREE.MeshBasicMaterial({ color: 0xffffff, side: THREE.DoubleSide, transparent: true, opacity: 0, depthWrite: false, blending: THREE.AdditiveBlending });
      const mesh = new THREE.Mesh(particleGeo, mat);
      mesh.visible = false;
      scene.add(mesh);
      return { mesh, mat, active: false, vx: 0, vy: 0, vz: 0, age: 0, life: 1 };
    });

    const ringGeo = new THREE.RingGeometry(0.34, 0.5, 24);
    const rings: Ring[] = Array.from({ length: 6 }, () => {
      const mat = new THREE.MeshBasicMaterial({ color: 0xfff1c9, transparent: true, opacity: 0, side: THREE.DoubleSide, depthWrite: false, blending: THREE.AdditiveBlending });
      const mesh = new THREE.Mesh(ringGeo, mat);
      mesh.visible = false;
      scene.add(mesh);
      return { mesh, mat, age: 0, life: 0.5 };
    });

    let pCursor = 0;
    let rCursor = 0;
    const burst = (x: number, y: number, z: number) => {
      const hue = Math.random();
      for (let k = 0; k < (restrained ? 10 : 22); k++) {
        const p = particles[pCursor % particles.length];
        pCursor += 1;
        if (!p) continue;
        const a = Math.random() * Math.PI * 2;
        const sp = restrained ? 1.2 + Math.random() * 1.4 : 2.2 + Math.random() * 3.4;
        p.mesh.position.set(x, y, z);
        p.vx = Math.cos(a) * sp;
        p.vy = Math.sin(a) * sp * 0.9 + 1.2;
        p.vz = (Math.random() * 2 - 1) * 1.2;
        p.age = 0;
        p.life = 0.75 + Math.random() * 0.7;
        p.mat.color.setHSL((hue + Math.random() * 0.25) % 1, 0.85, 0.68);
        p.mat.opacity = 1;
        p.mesh.scale.setScalar(0.6 + Math.random() * 0.9);
        p.mesh.visible = true;
        p.active = true;
      }
      const r = rings[rCursor % rings.length];
      rCursor += 1;
      if (r) {
        r.mesh.position.set(x, y, z);
        r.age = 0;
        r.life = 0.5;
        r.mat.color.setHSL(hue, 0.9, 0.75);
        r.mat.opacity = 0.9;
        r.mesh.scale.setScalar(0.4);
        r.mesh.visible = true;
      }
    };

    let frame = 0;
    let last = performance.now();
    const animate = (now: number) => {
      const dt = Math.min((now - last) / 1000, 0.05);
      last = now;
      const t = now / 1000;
      const hw = halfWidth();
      balloons.forEach((b) => {
        b.material.color.setHSL((b.hue + t * 0.05) % 1, 0.7, 0.72);
        b.group.position.y += b.rise * dt;
        b.group.position.x = b.baseX + Math.sin(t * b.sway + b.phase) * 0.6;
        b.group.rotation.z = Math.sin(t * 0.8 + b.phase) * 0.15;
        b.group.rotation.y = Math.cos(t * 0.5 + b.phase) * 0.3;
        if (b.group.position.y > TOP + 2) {
          b.group.position.y = BOTTOM - 1;
          b.baseX = (Math.random() * 2 - 1) * hw;
        }
      });
      confetti.forEach((c) => {
        (c.mesh.material as THREE.MeshBasicMaterial).color.setHSL((c.hue + t * 0.08) % 1, 0.8, 0.7);
        c.mesh.position.y -= c.fall * dt;
        c.mesh.position.x += Math.sin(t + c.phase) * 0.004;
        c.mesh.rotation.x += c.spin * dt;
        c.mesh.rotation.y += c.spin * 0.7 * dt;
        if (c.mesh.position.y < BOTTOM) {
          c.mesh.position.y = TOP + 1;
          c.mesh.position.x = (Math.random() * 2 - 1) * hw;
        }
      });
      starMat.opacity = 0.45 + Math.sin(t * 2.2) * 0.35;
      starMat.size = 0.1 + Math.sin(t * 3.1) * 0.04;
      stars.rotation.z = Math.sin(t * 0.1) * 0.05;
      streamers.forEach((s) => {
        s.line.rotation.y = t * 0.8 + s.phase;
        s.line.rotation.z = Math.sin(t * 0.9 + s.phase) * 0.12;
        s.mat.color.setHSL((s.hue + t * 0.05) % 1, 0.75, 0.7);
      });

      // Crackers sway, then pop into a burst of sparks
      crackers.forEach((c) => {
        c.group.position.y = c.baseY + Math.sin(t * 0.7 + c.phase) * 0.35;
        c.group.position.x = c.baseX + Math.sin(t * 0.45 + c.phase) * 0.5;
        c.group.rotation.z = Math.sin(t * 1.3 + c.phase) * 0.35;
        const near = c.nextPop - t;
        if (near > 0 && near < 0.6) {
          c.bodyMat.emissive.setHSL(0.09, 0.9, (0.6 - near) * 0.9);
        } else {
          c.bodyMat.emissive.setRGB(0, 0, 0);
        }
        if (t >= c.nextPop) {
          burst(c.group.position.x, c.group.position.y, c.group.position.z);
          c.nextPop = t + (restrained ? 6 + Math.random() * 5 : 1.8 + Math.random() * 2.8);
          c.baseX = (Math.random() * 2 - 1) * hw * 0.9;
          c.baseY = BOTTOM + 2.5 + Math.random() * (TOP - BOTTOM - 4);
        }
      });

      particles.forEach((p) => {
        if (!p.active) return;
        p.age += dt;
        if (p.age >= p.life) {
          p.active = false;
          p.mesh.visible = false;
          p.mat.opacity = 0;
          return;
        }
        p.vy -= 4.2 * dt;
        p.vx *= 1 - 1.6 * dt;
        p.vz *= 1 - 1.6 * dt;
        p.mesh.position.x += p.vx * dt;
        p.mesh.position.y += p.vy * dt;
        p.mesh.position.z += p.vz * dt;
        p.mesh.rotation.z += 6 * dt;
        p.mesh.rotation.x += 4 * dt;
        p.mat.opacity = 1 - p.age / p.life;
      });

      rings.forEach((r) => {
        if (!r.mesh.visible) return;
        r.age += dt;
        if (r.age >= r.life) {
          r.mesh.visible = false;
          r.mat.opacity = 0;
          return;
        }
        const k = r.age / r.life;
        r.mesh.scale.setScalar(0.4 + k * (restrained ? 1.1 : 2.6));
        r.mat.opacity = 0.9 * (1 - k);
      });

      renderer.render(scene, camera);
      frame = window.requestAnimationFrame(animate);
    };
    frame = window.requestAnimationFrame(animate);

    const resize = () => { camera.aspect = window.innerWidth / window.innerHeight; camera.updateProjectionMatrix(); renderer.setSize(window.innerWidth, window.innerHeight); };
    window.addEventListener("resize", resize);
    return () => {
      window.cancelAnimationFrame(frame);
      window.removeEventListener("resize", resize);
      scene.traverse((o) => { if (o instanceof THREE.Mesh || o instanceof THREE.Line || o instanceof THREE.Points) { o.geometry.dispose(); (o.material as THREE.Material).dispose(); } });
      renderer.dispose();
      renderer.domElement.remove();
    };
  }, [restrained]);

  return <div ref={host} className="three-balloons" aria-hidden="true" />;
}
