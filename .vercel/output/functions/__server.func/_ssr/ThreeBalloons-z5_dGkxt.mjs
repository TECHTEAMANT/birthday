import { i as __toESM } from "../_runtime.mjs";
import { a as require_jsx_runtime, o as require_react } from "../_libs/react+tanstack__react-query.mjs";
import { _ as PointsMaterial, a as ConeGeometry, b as SphereGeometry, c as Line, d as MeshBasicMaterial, f as MeshPhysicalMaterial, g as Points, h as PointLight, i as BufferGeometry, l as LineBasicMaterial, m as PlaneGeometry, n as AmbientLight, o as CylinderGeometry, p as PerspectiveCamera, r as BufferAttribute, s as Group, t as WebGLRenderer, u as Mesh, v as RingGeometry, x as Vector3, y as Scene } from "../_libs/three.mjs";
//#region node_modules/.nitro/vite/services/ssr/assets/ThreeBalloons-z5_dGkxt.js
var import_react = /* @__PURE__ */ __toESM(require_react());
var import_jsx_runtime = require_jsx_runtime();
var colors = [
	15899304,
	12890088,
	16107391,
	12114404,
	15708873,
	16242600,
	14970758,
	14201178
];
var BOTTOM = -8.5;
function ThreeBalloons({ restrained = false }) {
	const host = (0, import_react.useRef)(null);
	(0, import_react.useEffect)(() => {
		if (!host.current) return;
		const element = host.current;
		const BALLOONS = restrained ? 6 : 16;
		const CONFETTI = restrained ? 28 : 140;
		const CRACKERS = restrained ? 2 : 7;
		const PARTICLES = restrained ? 48 : 180;
		const scene = new Scene();
		const camera = new PerspectiveCamera(42, window.innerWidth / window.innerHeight, .1, 100);
		camera.position.z = 14;
		const renderer = new WebGLRenderer({
			alpha: true,
			antialias: true
		});
		renderer.setPixelRatio(Math.min(window.devicePixelRatio, 2));
		renderer.setSize(window.innerWidth, window.innerHeight);
		renderer.setClearColor(0, 0);
		element.appendChild(renderer.domElement);
		scene.add(new AmbientLight(16777215, 1.6));
		const key = new PointLight(16767455, 3, 30);
		key.position.set(-5, 7, 9);
		scene.add(key);
		const fill = new PointLight(13286143, 2, 30);
		fill.position.set(6, -3, 6);
		scene.add(fill);
		const halfWidth = () => Math.tan(camera.fov * Math.PI / 360) * camera.position.z * camera.aspect;
		const balloons = Array.from({ length: BALLOONS }, (_, i) => {
			const color = colors[i % colors.length] ?? 15899304;
			const group = new Group();
			const material = new MeshPhysicalMaterial({
				color,
				roughness: .2,
				metalness: .05,
				clearcoat: 1,
				clearcoatRoughness: .12
			});
			const body = new Mesh(new SphereGeometry(.72, 32, 24), material);
			body.scale.set(.84, 1.1, .84);
			group.add(body);
			const knot = new Mesh(new ConeGeometry(.12, .22, 6), material);
			knot.position.y = -.86;
			knot.rotation.z = Math.PI;
			group.add(knot);
			const pts = Array.from({ length: 12 }, (_, k) => new Vector3(Math.sin(k * .9) * .08, -.95 - k * .24, 0));
			group.add(new Line(new BufferGeometry().setFromPoints(pts), new LineBasicMaterial({
				color: 16172741,
				transparent: true,
				opacity: .6
			})));
			const scale = restrained ? .4 + Math.random() * .25 : .7 + Math.random() * .6;
			group.scale.setScalar(scale);
			group.position.set((Math.random() * 2 - 1) * halfWidth(), BOTTOM + Math.random() * 16, -Math.random() * 4);
			scene.add(group);
			return {
				group,
				material,
				hue: Math.random(),
				phase: Math.random() * Math.PI * 2,
				rise: .55 + Math.random() * .6,
				sway: .4 + Math.random() * .5,
				baseX: group.position.x
			};
		});
		const confettiGeo = new PlaneGeometry(.12, .22);
		const confetti = Array.from({ length: CONFETTI }, (_, i) => {
			const mesh = new Mesh(confettiGeo, new MeshBasicMaterial({
				color: colors[i % colors.length] ?? 14201178,
				side: 2,
				transparent: true,
				opacity: .85
			}));
			mesh.position.set((Math.random() * 2 - 1) * halfWidth(), BOTTOM + Math.random() * 16, -Math.random() * 6);
			scene.add(mesh);
			return {
				mesh,
				hue: Math.random(),
				fall: .5 + Math.random() * .9,
				spin: 1 + Math.random() * 3,
				phase: Math.random() * 6
			};
		});
		const starCount = restrained ? 20 : 90;
		const starPos = new Float32Array(starCount * 3);
		for (let i = 0; i < starCount; i++) {
			starPos[i * 3] = (Math.random() * 2 - 1) * halfWidth() * 1.1;
			starPos[i * 3 + 1] = BOTTOM + Math.random() * 16;
			starPos[i * 3 + 2] = -2 - Math.random() * 6;
		}
		const starGeo = new BufferGeometry();
		starGeo.setAttribute("position", new BufferAttribute(starPos, 3));
		const starMat = new PointsMaterial({
			color: 16773577,
			size: .12,
			transparent: true,
			opacity: .8,
			blending: 2,
			depthWrite: false
		});
		const stars = new Points(starGeo, starMat);
		scene.add(stars);
		const streamerCount = restrained ? 3 : 10;
		const streamers = Array.from({ length: streamerCount }, (_, i) => {
			const pts = Array.from({ length: 40 }, (_, k) => new Vector3(Math.sin(k * .55) * .25, -k * .09, Math.cos(k * .55) * .25));
			const mat = new LineBasicMaterial({
				color: colors[i % colors.length] ?? 14201178,
				transparent: true,
				opacity: .8
			});
			const line = new Line(new BufferGeometry().setFromPoints(pts), mat);
			line.position.set(((i + .5) / streamerCount * 2 - 1) * halfWidth(), 6.9 + Math.random() * .4, -3);
			scene.add(line);
			return {
				line,
				mat,
				hue: i / 10,
				phase: Math.random() * 6
			};
		});
		const crackers = Array.from({ length: CRACKERS }, (_, i) => {
			const group = new Group();
			const bodyMat = new MeshPhysicalMaterial({
				color: colors[i % colors.length] ?? 14970758,
				roughness: .35,
				metalness: .2,
				clearcoat: .8
			});
			const body = new Mesh(new CylinderGeometry(.13, .13, .6, 12), bodyMat);
			group.add(body);
			const cap = new Mesh(new ConeGeometry(.15, .16, 12), new MeshPhysicalMaterial({
				color: 14201178,
				roughness: .3,
				metalness: .6
			}));
			cap.position.y = .36;
			group.add(cap);
			const fuse = Array.from({ length: 6 }, (_, k) => new Vector3(Math.sin(k * .8) * .05, .44 + k * .09, 0));
			group.add(new Line(new BufferGeometry().setFromPoints(fuse), new LineBasicMaterial({
				color: 16773577,
				transparent: true,
				opacity: .85
			})));
			const baseX = ((i + .5) / CRACKERS * 2 - 1) * halfWidth() * .85;
			const baseY = -6 + Math.random() * 12;
			group.position.set(baseX, baseY, -1 - Math.random() * 2);
			group.rotation.z = Math.random() * .6 - .3;
			scene.add(group);
			return {
				group,
				bodyMat,
				nextPop: performance.now() / 1e3 + 1 + Math.random() * 3,
				phase: Math.random() * 6,
				baseX,
				baseY
			};
		});
		const particleGeo = new PlaneGeometry(.1, .16);
		const particles = Array.from({ length: PARTICLES }, () => {
			const mat = new MeshBasicMaterial({
				color: 16777215,
				side: 2,
				transparent: true,
				opacity: 0,
				depthWrite: false,
				blending: 2
			});
			const mesh = new Mesh(particleGeo, mat);
			mesh.visible = false;
			scene.add(mesh);
			return {
				mesh,
				mat,
				active: false,
				vx: 0,
				vy: 0,
				vz: 0,
				age: 0,
				life: 1
			};
		});
		const ringGeo = new RingGeometry(.34, .5, 24);
		const rings = Array.from({ length: 6 }, () => {
			const mat = new MeshBasicMaterial({
				color: 16773577,
				transparent: true,
				opacity: 0,
				side: 2,
				depthWrite: false,
				blending: 2
			});
			const mesh = new Mesh(ringGeo, mat);
			mesh.visible = false;
			scene.add(mesh);
			return {
				mesh,
				mat,
				age: 0,
				life: .5
			};
		});
		let pCursor = 0;
		let rCursor = 0;
		const burst = (x, y, z) => {
			const hue = Math.random();
			for (let k = 0; k < (restrained ? 10 : 22); k++) {
				const p = particles[pCursor % particles.length];
				pCursor += 1;
				if (!p) continue;
				const a = Math.random() * Math.PI * 2;
				const sp = restrained ? 1.2 + Math.random() * 1.4 : 2.2 + Math.random() * 3.4;
				p.mesh.position.set(x, y, z);
				p.vx = Math.cos(a) * sp;
				p.vy = Math.sin(a) * sp * .9 + 1.2;
				p.vz = (Math.random() * 2 - 1) * 1.2;
				p.age = 0;
				p.life = .75 + Math.random() * .7;
				p.mat.color.setHSL((hue + Math.random() * .25) % 1, .85, .68);
				p.mat.opacity = 1;
				p.mesh.scale.setScalar(.6 + Math.random() * .9);
				p.mesh.visible = true;
				p.active = true;
			}
			const r = rings[rCursor % rings.length];
			rCursor += 1;
			if (r) {
				r.mesh.position.set(x, y, z);
				r.age = 0;
				r.life = .5;
				r.mat.color.setHSL(hue, .9, .75);
				r.mat.opacity = .9;
				r.mesh.scale.setScalar(.4);
				r.mesh.visible = true;
			}
		};
		let frame = 0;
		let last = performance.now();
		const animate = (now) => {
			const dt = Math.min((now - last) / 1e3, .05);
			last = now;
			const t = now / 1e3;
			const hw = halfWidth();
			balloons.forEach((b) => {
				b.material.color.setHSL((b.hue + t * .05) % 1, .7, .72);
				b.group.position.y += b.rise * dt;
				b.group.position.x = b.baseX + Math.sin(t * b.sway + b.phase) * .6;
				b.group.rotation.z = Math.sin(t * .8 + b.phase) * .15;
				b.group.rotation.y = Math.cos(t * .5 + b.phase) * .3;
				if (b.group.position.y > 9.5) {
					b.group.position.y = -9.5;
					b.baseX = (Math.random() * 2 - 1) * hw;
				}
			});
			confetti.forEach((c) => {
				c.mesh.material.color.setHSL((c.hue + t * .08) % 1, .8, .7);
				c.mesh.position.y -= c.fall * dt;
				c.mesh.position.x += Math.sin(t + c.phase) * .004;
				c.mesh.rotation.x += c.spin * dt;
				c.mesh.rotation.y += c.spin * .7 * dt;
				if (c.mesh.position.y < BOTTOM) {
					c.mesh.position.y = 8.5;
					c.mesh.position.x = (Math.random() * 2 - 1) * hw;
				}
			});
			starMat.opacity = .45 + Math.sin(t * 2.2) * .35;
			starMat.size = .1 + Math.sin(t * 3.1) * .04;
			stars.rotation.z = Math.sin(t * .1) * .05;
			streamers.forEach((s) => {
				s.line.rotation.y = t * .8 + s.phase;
				s.line.rotation.z = Math.sin(t * .9 + s.phase) * .12;
				s.mat.color.setHSL((s.hue + t * .05) % 1, .75, .7);
			});
			crackers.forEach((c) => {
				c.group.position.y = c.baseY + Math.sin(t * .7 + c.phase) * .35;
				c.group.position.x = c.baseX + Math.sin(t * .45 + c.phase) * .5;
				c.group.rotation.z = Math.sin(t * 1.3 + c.phase) * .35;
				const near = c.nextPop - t;
				if (near > 0 && near < .6) c.bodyMat.emissive.setHSL(.09, .9, (.6 - near) * .9);
				else c.bodyMat.emissive.setRGB(0, 0, 0);
				if (t >= c.nextPop) {
					burst(c.group.position.x, c.group.position.y, c.group.position.z);
					c.nextPop = t + (restrained ? 6 + Math.random() * 5 : 1.8 + Math.random() * 2.8);
					c.baseX = (Math.random() * 2 - 1) * hw * .9;
					c.baseY = -6 + Math.random() * 12;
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
				r.mesh.scale.setScalar(.4 + k * (restrained ? 1.1 : 2.6));
				r.mat.opacity = .9 * (1 - k);
			});
			renderer.render(scene, camera);
			frame = window.requestAnimationFrame(animate);
		};
		frame = window.requestAnimationFrame(animate);
		const resize = () => {
			camera.aspect = window.innerWidth / window.innerHeight;
			camera.updateProjectionMatrix();
			renderer.setSize(window.innerWidth, window.innerHeight);
		};
		window.addEventListener("resize", resize);
		return () => {
			window.cancelAnimationFrame(frame);
			window.removeEventListener("resize", resize);
			scene.traverse((o) => {
				if (o instanceof Mesh || o instanceof Line || o instanceof Points) {
					o.geometry.dispose();
					o.material.dispose();
				}
			});
			renderer.dispose();
			renderer.domElement.remove();
		};
	}, [restrained]);
	return /* @__PURE__ */ (0, import_jsx_runtime.jsx)("div", {
		ref: host,
		className: "three-balloons",
		"aria-hidden": "true"
	});
}
//#endregion
export { ThreeBalloons as t };
