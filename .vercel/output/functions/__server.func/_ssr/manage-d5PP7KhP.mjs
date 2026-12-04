import { i as __toESM } from "../_runtime.mjs";
import { U as isRedirect, b as useRouter, y as Link } from "../_libs/@tanstack/react-router+[...].mjs";
import { a as require_jsx_runtime, i as useQueryClient, n as useQuery, o as require_react } from "../_libs/react+tanstack__react-query.mjs";
import { a as finishUpload, n as contentQuery, o as removeMediaFn, r as createUpload, t as addWishFn } from "./celebration-DcuChQH8.mjs";
//#region node_modules/.nitro/vite/services/ssr/assets/manage-d5PP7KhP.js
var import_react = /* @__PURE__ */ __toESM(require_react());
var import_jsx_runtime = require_jsx_runtime();
function useServerFn(serverFn) {
	const router = useRouter();
	return import_react.useCallback(async (...args) => {
		try {
			const res = await serverFn(...args);
			if (isRedirect(res)) throw res;
			return res;
		} catch (err) {
			if (isRedirect(err)) {
				err.options._fromLocation = router.stores.location.get();
				return router.navigate(router.resolveRedirect(err).options);
			}
			throw err;
		}
	}, [router, serverFn]);
}
function ManagePage() {
	const qc = useQueryClient();
	const { data } = useQuery(contentQuery);
	const content = data ?? {
		media: [],
		wishes: []
	};
	const [name, setName] = (0, import_react.useState)("");
	const [message, setMessage] = (0, import_react.useState)("");
	const [busy, setBusy] = (0, import_react.useState)(false);
	const [error, setError] = (0, import_react.useState)("");
	const saveWish = useServerFn(addWishFn);
	const startUpload = useServerFn(createUpload);
	const endUpload = useServerFn(finishUpload);
	const deleteMedia = useServerFn(removeMediaFn);
	const refresh = () => qc.invalidateQueries({ queryKey: contentQuery.queryKey });
	async function onMedia(event) {
		const files = Array.from(event.target.files || []).filter((f) => f.type.startsWith("image/") || f.type.startsWith("video/"));
		setBusy(true);
		setError("");
		try {
			for (const f of files) {
				const { path, uploadUrl } = await startUpload({ data: {
					name: f.name.slice(0, 300),
					contentType: f.type
				} });
				const up = await fetch(uploadUrl, {
					method: "PUT",
					headers: {
						"x-ms-blob-type": "BlockBlob",
						"Content-Type": f.type
					},
					body: f
				});
				if (!up.ok) throw new Error(`Upload failed (${up.status})`);
				await endUpload({ data: {
					path,
					name: f.name.slice(0, 300),
					type: f.type.startsWith("video/") ? "video" : "image"
				} });
			}
		} catch {
			setError("Some files could not be uploaded. Please try again.");
		}
		setBusy(false);
		event.target.value = "";
		refresh();
	}
	async function onWish(event) {
		event.preventDefault();
		if (!name.trim() || !message.trim()) return;
		setError("");
		try {
			await saveWish({ data: {
				name: name.trim(),
				message: message.trim()
			} });
			setName("");
			setMessage("");
		} catch {
			setError("The wish could not be saved. Please try again.");
		}
		refresh();
	}
	async function onRemove(item) {
		try {
			await deleteMedia({ data: { id: item.id } });
		} catch {
			setError("That item could not be removed.");
		}
		refresh();
	}
	return /* @__PURE__ */ (0, import_jsx_runtime.jsxs)("main", {
		className: "manage-page",
		children: [
			/* @__PURE__ */ (0, import_jsx_runtime.jsxs)("header", {
				className: "manage-header",
				children: [
					/* @__PURE__ */ (0, import_jsx_runtime.jsx)("p", {
						className: "eyebrow",
						children: "Accountsntax.com"
					}),
					/* @__PURE__ */ (0, import_jsx_runtime.jsx)("h1", { children: "Birthday celebration setup" }),
					/* @__PURE__ */ (0, import_jsx_runtime.jsxs)("p", { children: [
						"Upload the presentation media and collect wishes here. Open ",
						/* @__PURE__ */ (0, import_jsx_runtime.jsx)(Link, {
							to: "/display",
							target: "_blank",
							rel: "noreferrer",
							children: "/display"
						}),
						" on the projector."
					] })
				]
			}),
			/* @__PURE__ */ (0, import_jsx_runtime.jsxs)("section", {
				className: "manage-grid",
				children: [/* @__PURE__ */ (0, import_jsx_runtime.jsxs)("div", {
					className: "manage-card",
					children: [
						/* @__PURE__ */ (0, import_jsx_runtime.jsx)("h2", { children: "Images and videos" }),
						/* @__PURE__ */ (0, import_jsx_runtime.jsx)("p", {
							className: "manage-hint",
							children: "The projector will show one item at a time. Images and videos are accepted."
						}),
						/* @__PURE__ */ (0, import_jsx_runtime.jsxs)("label", {
							className: "upload-button",
							children: [busy ? "Uploading files…" : "Choose media", /* @__PURE__ */ (0, import_jsx_runtime.jsx)("input", {
								type: "file",
								accept: "image/*,video/*",
								multiple: true,
								onChange: onMedia,
								disabled: busy
							})]
						}),
						/* @__PURE__ */ (0, import_jsx_runtime.jsx)("div", {
							className: "media-list",
							children: content.media.map((item) => /* @__PURE__ */ (0, import_jsx_runtime.jsxs)("article", { children: [/* @__PURE__ */ (0, import_jsx_runtime.jsxs)("span", { children: [
								item.type === "video" ? "Video" : "Image",
								": ",
								item.name
							] }), /* @__PURE__ */ (0, import_jsx_runtime.jsx)("button", {
								type: "button",
								onClick: () => onRemove(item),
								children: "Remove"
							})] }, item.id))
						})
					]
				}), /* @__PURE__ */ (0, import_jsx_runtime.jsxs)("div", {
					className: "manage-card",
					children: [
						/* @__PURE__ */ (0, import_jsx_runtime.jsx)("h2", { children: "Add a wish" }),
						/* @__PURE__ */ (0, import_jsx_runtime.jsxs)("form", {
							className: "wish-form",
							onSubmit: onWish,
							children: [
								/* @__PURE__ */ (0, import_jsx_runtime.jsxs)("label", { children: ["Name", /* @__PURE__ */ (0, import_jsx_runtime.jsx)("input", {
									value: name,
									maxLength: 120,
									onChange: (e) => setName(e.target.value),
									required: true
								})] }),
								/* @__PURE__ */ (0, import_jsx_runtime.jsxs)("label", { children: ["Birthday wish", /* @__PURE__ */ (0, import_jsx_runtime.jsx)("textarea", {
									value: message,
									maxLength: 2e3,
									onChange: (e) => setMessage(e.target.value),
									rows: 5,
									required: true
								})] }),
								/* @__PURE__ */ (0, import_jsx_runtime.jsx)("button", {
									type: "submit",
									children: "Publish wish"
								})
							]
						}),
						/* @__PURE__ */ (0, import_jsx_runtime.jsx)("div", {
							className: "manage-wishes",
							children: content.wishes.map((wish) => /* @__PURE__ */ (0, import_jsx_runtime.jsxs)("p", { children: [
								/* @__PURE__ */ (0, import_jsx_runtime.jsx)("strong", { children: wish.name }),
								": ",
								wish.message
							] }, wish.id))
						})
					]
				})]
			}),
			error && /* @__PURE__ */ (0, import_jsx_runtime.jsx)("p", {
				className: "storage-warning",
				role: "alert",
				children: error
			}),
			/* @__PURE__ */ (0, import_jsx_runtime.jsx)("p", {
				className: "storage-warning",
				children: "Saved online: the projector page picks up changes from any device within a few seconds."
			})
		]
	});
}
//#endregion
export { ManagePage as component };
