import { a as TSS_SERVER_FUNCTION, l as createServerFn } from "./createServerFn-yTfeHp1H.mjs";
import { n as object, r as string, t as _enum } from "../_libs/zod.mjs";
import { n as BlobSASPermissions, r as StorageSharedKeyCredential, t as BlobServiceClient } from "../_libs/@azure/storage-blob+[...].mjs";
//#region node_modules/.nitro/vite/services/ssr/assets/celebration.functions-B2JQMUB9.js
var createServerRpc = (serverFnMeta, splitImportFn) => {
	const url = "/_serverFn/" + serverFnMeta.id;
	return Object.assign(splitImportFn, {
		url,
		serverFnMeta,
		[TSS_SERVER_FUNCTION]: true
	});
};
var DEFAULT_MEDIA_CONTAINER = "celebration-media";
var DEFAULT_DATA_CONTAINER = "celebration-data";
var storagePromise;
function createBlobServiceClient() {
	const connectionString = process.env["AZURE_STORAGE_CONNECTION_STRING"]?.trim();
	if (connectionString) return BlobServiceClient.fromConnectionString(connectionString);
	const accountName = process.env["AZURE_STORAGE_ACCOUNT_NAME"]?.trim();
	const accountKey = process.env["AZURE_STORAGE_ACCOUNT_KEY"]?.trim();
	if (accountName && accountKey) {
		const credential = new StorageSharedKeyCredential(accountName, accountKey);
		return new BlobServiceClient(`https://${accountName}.blob.core.windows.net`, credential);
	}
	throw new Error("Missing Azure Storage configuration. Set AZURE_STORAGE_CONNECTION_STRING (or AZURE_STORAGE_ACCOUNT_NAME and AZURE_STORAGE_ACCOUNT_KEY).");
}
async function initStorage() {
	const serviceClient = createBlobServiceClient();
	const mediaContainerName = process.env["AZURE_STORAGE_MEDIA_CONTAINER"]?.trim() || process.env["AZURE_STORAGE_CONTAINER_NAME"]?.trim() || DEFAULT_MEDIA_CONTAINER;
	const dataContainerName = process.env["AZURE_STORAGE_DATA_CONTAINER"]?.trim() || DEFAULT_DATA_CONTAINER;
	const mediaContainer = serviceClient.getContainerClient(mediaContainerName);
	const dataContainer = serviceClient.getContainerClient(dataContainerName);
	await Promise.all([mediaContainer.createIfNotExists(), dataContainer.createIfNotExists()]);
	return {
		mediaContainer,
		dataContainer
	};
}
function getStorage() {
	if (!storagePromise) storagePromise = initStorage().catch((err) => {
		storagePromise = void 0;
		throw err;
	});
	return storagePromise;
}
async function createReadSasUrl(blobName, expiresInSeconds = 21600) {
	const { mediaContainer } = await getStorage();
	return mediaContainer.getBlockBlobClient(blobName).generateSasUrl({
		permissions: BlobSASPermissions.parse("r"),
		expiresOn: new Date(Date.now() + expiresInSeconds * 1e3)
	});
}
async function createUploadSasUrl(blobName, expiresInSeconds = 900) {
	const { mediaContainer } = await getStorage();
	return mediaContainer.getBlockBlobClient(blobName).generateSasUrl({
		permissions: BlobSASPermissions.parse("cw"),
		expiresOn: new Date(Date.now() + expiresInSeconds * 1e3)
	});
}
async function deleteMediaBlob(blobName) {
	const { mediaContainer } = await getStorage();
	await mediaContainer.getBlockBlobClient(blobName).deleteIfExists();
}
async function listJsonBlobs(prefix) {
	const { dataContainer } = await getStorage();
	const names = [];
	for await (const blob of dataContainer.listBlobsFlat({ prefix })) names.push(blob.name);
	return await Promise.all(names.map(async (name) => {
		const buf = await dataContainer.getBlockBlobClient(name).downloadToBuffer();
		return JSON.parse(buf.toString("utf-8"));
	}));
}
async function readJsonBlob(blobName) {
	const { dataContainer } = await getStorage();
	const client = dataContainer.getBlockBlobClient(blobName);
	if (!await client.exists()) return null;
	const buf = await client.downloadToBuffer();
	return JSON.parse(buf.toString("utf-8"));
}
async function putJsonBlob(blobName, payload) {
	const { dataContainer } = await getStorage();
	const body = JSON.stringify(payload);
	await dataContainer.getBlockBlobClient(blobName).upload(body, Buffer.byteLength(body), { blobHTTPHeaders: { blobContentType: "application/json" } });
}
async function deleteJsonBlob(blobName) {
	const { dataContainer } = await getStorage();
	await dataContainer.getBlockBlobClient(blobName).deleteIfExists();
}
var getContent_createServerFn_handler = createServerRpc({
	id: "977a2b120799e7ce71dabd23d55dc0d3fc1fa684854f985d52d3c60923441fbd",
	name: "getContent",
	filename: "src/lib/celebration.functions.ts"
}, (opts) => getContent.__executeServer(opts));
var getContent = createServerFn({ method: "GET" }).handler(getContent_createServerFn_handler, async () => {
	const [mediaRows, wishRows] = await Promise.all([listJsonBlobs("media/"), listJsonBlobs("wishes/")]);
	mediaRows.sort((a, b) => a.createdAt.localeCompare(b.createdAt));
	wishRows.sort((a, b) => a.createdAt.localeCompare(b.createdAt));
	const signedUrls = await Promise.all(mediaRows.map((row) => createReadSasUrl(row.path)));
	return {
		media: mediaRows.map((r, i) => ({
			id: r.id,
			type: r.type === "video" ? "video" : "image",
			path: r.path,
			name: r.name,
			src: signedUrls[i] ?? ""
		})),
		wishes: wishRows.map((w) => ({
			id: w.id,
			name: w.name,
			message: w.message
		}))
	};
});
var addWishFn_createServerFn_handler = createServerRpc({
	id: "05c04ff7f4d934f60d3b508263fc1089146752e6df3ef74c6ff0ab7949ed3485",
	name: "addWishFn",
	filename: "src/lib/celebration.functions.ts"
}, (opts) => addWishFn.__executeServer(opts));
var addWishFn = createServerFn({ method: "POST" }).inputValidator((d) => object({
	name: string().trim().min(1).max(120),
	message: string().trim().min(1).max(2e3)
}).parse(d)).handler(addWishFn_createServerFn_handler, async ({ data }) => {
	const id = crypto.randomUUID();
	const record = {
		id,
		name: data.name,
		message: data.message,
		createdAt: (/* @__PURE__ */ new Date()).toISOString()
	};
	await putJsonBlob(`wishes/${id}.json`, record);
	return { ok: true };
});
var createUpload_createServerFn_handler = createServerRpc({
	id: "5ee05bdd786170815e377c6e3f18e5569174b4d2cba1196fda30402a57b05801",
	name: "createUpload",
	filename: "src/lib/celebration.functions.ts"
}, (opts) => createUpload.__executeServer(opts));
var createUpload = createServerFn({ method: "POST" }).inputValidator((d) => object({
	name: string().min(1).max(300),
	contentType: string().regex(/^(image|video)\//)
}).parse(d)).handler(createUpload_createServerFn_handler, async ({ data }) => {
	const ext = (data.name.split(".").pop() ?? "bin").replace(/[^a-z0-9]/gi, "").slice(0, 8) || "bin";
	const path = `${crypto.randomUUID()}.${ext}`;
	return {
		path,
		uploadUrl: await createUploadSasUrl(path)
	};
});
var finishUpload_createServerFn_handler = createServerRpc({
	id: "cc7b604aceca9cc52421019bd5631ce3fe09c71a0a69e7e026242c23c785c3c0",
	name: "finishUpload",
	filename: "src/lib/celebration.functions.ts"
}, (opts) => finishUpload.__executeServer(opts));
var finishUpload = createServerFn({ method: "POST" }).inputValidator((d) => object({
	path: string().regex(/^[0-9a-f-]{36}\.[a-z0-9]{1,8}$/i),
	name: string().min(1).max(300),
	type: _enum(["image", "video"])
}).parse(d)).handler(finishUpload_createServerFn_handler, async ({ data }) => {
	const id = crypto.randomUUID();
	const record = {
		id,
		type: data.type,
		path: data.path,
		name: data.name,
		createdAt: (/* @__PURE__ */ new Date()).toISOString()
	};
	await putJsonBlob(`media/${id}.json`, record);
	return { ok: true };
});
var removeMediaFn_createServerFn_handler = createServerRpc({
	id: "72c1ac140dd8fa763e953a8d610f160d2a75b627f4a2766373178a9bb05c329e",
	name: "removeMediaFn",
	filename: "src/lib/celebration.functions.ts"
}, (opts) => removeMediaFn.__executeServer(opts));
var removeMediaFn = createServerFn({ method: "POST" }).inputValidator((d) => object({ id: string().uuid() }).parse(d)).handler(removeMediaFn_createServerFn_handler, async ({ data }) => {
	const key = `media/${data.id}.json`;
	const row = await readJsonBlob(key);
	await deleteJsonBlob(key);
	if (row?.path) await deleteMediaBlob(row.path);
	return { ok: true };
});
//#endregion
export { addWishFn_createServerFn_handler, createUpload_createServerFn_handler, finishUpload_createServerFn_handler, getContent_createServerFn_handler, removeMediaFn_createServerFn_handler };
