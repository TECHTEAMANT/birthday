import { a as TSS_SERVER_FUNCTION, l as createServerFn } from "./createServerFn-yTfeHp1H.mjs";
import { n as object, r as string, t as _enum } from "../_libs/zod.mjs";
import { t as getServerFnById } from "../__23tanstack-start-server-fn-resolver-B_CEKuMQ.mjs";
import { t as queryOptions } from "../_libs/react+tanstack__react-query.mjs";
//#region node_modules/.nitro/vite/services/ssr/assets/celebration-DcuChQH8.js
var createSsrRpc = (functionId) => {
	const url = "/_serverFn/" + functionId;
	const serverFnMeta = { id: functionId };
	const fn = async (...args) => {
		return (await getServerFnById(functionId, { origin: "server" }))(...args);
	};
	return Object.assign(fn, {
		url,
		serverFnMeta,
		[TSS_SERVER_FUNCTION]: true
	});
};
var getContent = createServerFn({ method: "GET" }).handler(createSsrRpc("977a2b120799e7ce71dabd23d55dc0d3fc1fa684854f985d52d3c60923441fbd"));
var addWishFn = createServerFn({ method: "POST" }).inputValidator((d) => object({
	name: string().trim().min(1).max(120),
	message: string().trim().min(1).max(2e3)
}).parse(d)).handler(createSsrRpc("05c04ff7f4d934f60d3b508263fc1089146752e6df3ef74c6ff0ab7949ed3485"));
var createUpload = createServerFn({ method: "POST" }).inputValidator((d) => object({
	name: string().min(1).max(300),
	contentType: string().regex(/^(image|video)\//)
}).parse(d)).handler(createSsrRpc("5ee05bdd786170815e377c6e3f18e5569174b4d2cba1196fda30402a57b05801"));
var finishUpload = createServerFn({ method: "POST" }).inputValidator((d) => object({
	path: string().regex(/^[0-9a-f-]{36}\.[a-z0-9]{1,8}$/i),
	name: string().min(1).max(300),
	type: _enum(["image", "video"])
}).parse(d)).handler(createSsrRpc("cc7b604aceca9cc52421019bd5631ce3fe09c71a0a69e7e026242c23c785c3c0"));
var removeMediaFn = createServerFn({ method: "POST" }).inputValidator((d) => object({ id: string().uuid() }).parse(d)).handler(createSsrRpc("72c1ac140dd8fa763e953a8d610f160d2a75b627f4a2766373178a9bb05c329e"));
var demoContent = {
	media: [
		{
			id: "demo-balloons",
			type: "image",
			src: {
				version: 1,
				asset_id: "38aeb1b0-1b8e-43c3-a1ad-a045a2516618",
				project_id: "e4fa1407-9bdf-4738-a44b-843fab170300",
				url: "/__l5e/assets-v1/38aeb1b0-1b8e-43c3-a1ad-a045a2516618/birthday-balloons.jpg",
				r2_key: "a/v1/e4fa1407-9bdf-4738-a44b-843fab170300/38aeb1b0-1b8e-43c3-a1ad-a045a2516618/birthday-balloons.jpg",
				original_filename: "birthday-balloons.jpg",
				size: 163927,
				content_type: "image/jpeg",
				created_at: "2026-12-03T11:40:30Z"
			}.url,
			name: "Demo birthday balloons",
			path: ""
		},
		{
			id: "demo-lights",
			type: "image",
			src: {
				version: 1,
				asset_id: "5d774426-1ed3-427c-9a36-573ac9ccafcf",
				project_id: "e4fa1407-9bdf-4738-a44b-843fab170300",
				url: "/__l5e/assets-v1/5d774426-1ed3-427c-9a36-573ac9ccafcf/celebration-lights.jpg",
				r2_key: "a/v1/e4fa1407-9bdf-4738-a44b-843fab170300/5d774426-1ed3-427c-9a36-573ac9ccafcf/celebration-lights.jpg",
				original_filename: "celebration-lights.jpg",
				size: 458666,
				content_type: "image/jpeg",
				created_at: "2026-12-03T11:40:42Z"
			}.url,
			name: "Demo celebration lights",
			path: ""
		},
		{
			id: "demo-party",
			type: "image",
			src: {
				version: 1,
				asset_id: "f3aab276-754c-43e9-804a-de0c39eb1c3a",
				project_id: "e4fa1407-9bdf-4738-a44b-843fab170300",
				url: "/__l5e/assets-v1/f3aab276-754c-43e9-804a-de0c39eb1c3a/birthday-party.jpg",
				r2_key: "a/v1/e4fa1407-9bdf-4738-a44b-843fab170300/f3aab276-754c-43e9-804a-de0c39eb1c3a/birthday-party.jpg",
				original_filename: "birthday-party.jpg",
				size: 183250,
				content_type: "image/jpeg",
				created_at: "2026-12-03T11:40:37Z"
			}.url,
			name: "Demo birthday party",
			path: ""
		}
	],
	wishes: [{
		id: "demo-wish-1",
		name: "Accountsntax.com Team",
		message: "Wishing you a wonderful birthday filled with happiness, success, and beautiful moments!"
	}, {
		id: "demo-wish-2",
		name: "Your Team",
		message: "Happy Birthday, Sakshi! Thank you for inspiring us every day."
	}]
};
var contentQuery = queryOptions({
	queryKey: ["celebration-content"],
	queryFn: () => getContent(),
	refetchInterval: 3e3,
	structuralSharing: (old, next) => {
		const o = old;
		const n = next;
		if (!o) return n;
		const byId = new Map(o.media.map((x) => [x.id, x]));
		return {
			...n,
			media: n.media.map((x) => byId.get(x.id) ?? x)
		};
	}
});
//#endregion
export { finishUpload as a, demoContent as i, contentQuery as n, removeMediaFn as o, createUpload as r, addWishFn as t };
