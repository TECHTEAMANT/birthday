//#region node_modules/.nitro/vite/services/ssr/assets/__23tanstack-start-server-fn-resolver-B_CEKuMQ.js
var manifest = {
	"05c04ff7f4d934f60d3b508263fc1089146752e6df3ef74c6ff0ab7949ed3485": {
		functionName: "addWishFn_createServerFn_handler",
		importer: () => import("./_ssr/celebration.functions-B2JQMUB9.mjs")
	},
	"5ee05bdd786170815e377c6e3f18e5569174b4d2cba1196fda30402a57b05801": {
		functionName: "createUpload_createServerFn_handler",
		importer: () => import("./_ssr/celebration.functions-B2JQMUB9.mjs")
	},
	"72c1ac140dd8fa763e953a8d610f160d2a75b627f4a2766373178a9bb05c329e": {
		functionName: "removeMediaFn_createServerFn_handler",
		importer: () => import("./_ssr/celebration.functions-B2JQMUB9.mjs")
	},
	"977a2b120799e7ce71dabd23d55dc0d3fc1fa684854f985d52d3c60923441fbd": {
		functionName: "getContent_createServerFn_handler",
		importer: () => import("./_ssr/celebration.functions-B2JQMUB9.mjs")
	},
	"cc7b604aceca9cc52421019bd5631ce3fe09c71a0a69e7e026242c23c785c3c0": {
		functionName: "finishUpload_createServerFn_handler",
		importer: () => import("./_ssr/celebration.functions-B2JQMUB9.mjs")
	}
};
async function getServerFnById(id, access) {
	const serverFnInfo = manifest[id];
	if (!serverFnInfo) throw new Error("Server function info not found for " + id);
	const fnModule = serverFnInfo.module ??= await serverFnInfo.importer();
	if (!fnModule) throw new Error("Server function module not resolved for " + id);
	const action = fnModule[serverFnInfo.functionName];
	if (!action) throw new Error("Server function module export not resolved for serverFn ID: " + id);
	return action;
}
//#endregion
export { getServerFnById as t };
