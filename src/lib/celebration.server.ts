import {
  BlobSASPermissions,
  BlobServiceClient,
  StorageSharedKeyCredential,
  type ContainerClient,
} from "@azure/storage-blob";

const DEFAULT_MEDIA_CONTAINER = "celebration-media";
const DEFAULT_DATA_CONTAINER = "celebration-data";

type StorageContext = {
  mediaContainer: ContainerClient;
  dataContainer: ContainerClient;
};

let storagePromise: Promise<StorageContext> | undefined;

function cleanEnv(name: string): string | undefined {
  const raw = process.env[name]?.trim();
  if (!raw) return undefined;
  return raw.replace(/^["']|["']$/g, "").trim() || undefined;
}

function parseConnectionStringParts(connectionString: string): Record<string, string> {
  const parts: Record<string, string> = {};
  for (const segment of connectionString.split(";")) {
    const idx = segment.indexOf("=");
    if (idx <= 0) continue;
    const key = segment.slice(0, idx).trim();
    const val = segment.slice(idx + 1).trim();
    if (key && val) parts[key] = val;
  }
  return parts;
}

function createBlobServiceClient(): BlobServiceClient {
  const connectionString = cleanEnv("AZURE_STORAGE_CONNECTION_STRING");
  if (connectionString) {
    const parts = parseConnectionStringParts(connectionString);
    const accountName = parts["AccountName"]?.replace(/\s+/g, "");
    const accountKey = parts["AccountKey"]?.replace(/\s+/g, "");
    const endpointSuffix = (parts["EndpointSuffix"] || "core.windows.net").replace(/\s+/g, "");
    const protocol = (parts["DefaultEndpointsProtocol"] || "https").replace(/\s+/g, "");

    if (accountName && accountKey) {
      const endpoint = `${protocol}://${accountName}.blob.${endpointSuffix}`;
      try {
        const credential = new StorageSharedKeyCredential(accountName, accountKey);
        return new BlobServiceClient(endpoint, credential);
      } catch (err) {
        throw new Error(
          `Azure client init (${endpoint}) failed: ${err instanceof Error ? err.message : String(err)}`,
        );
      }
    }

    if (!connectionString.includes("AccountName=") || !connectionString.includes("AccountKey=")) {
      throw new Error(
        "AZURE_STORAGE_CONNECTION_STRING is not a valid connection string. Copy the full 'Connection string' (starting with DefaultEndpointsProtocol=https;AccountName=...;AccountKey=...), not just the Key.",
      );
    }

    try {
      return BlobServiceClient.fromConnectionString(connectionString);
    } catch (err) {
      throw new Error(
        `Azure client init failed: ${err instanceof Error ? err.message : String(err)}`,
      );
    }
  }

  const accountName = cleanEnv("AZURE_STORAGE_ACCOUNT_NAME")?.replace(/\s+/g, "");
  const accountKey = cleanEnv("AZURE_STORAGE_ACCOUNT_KEY")?.replace(/\s+/g, "");
  if (accountName && accountKey) {
    const endpoint = `https://${accountName}.blob.core.windows.net`;
    try {
      const credential = new StorageSharedKeyCredential(accountName, accountKey);
      return new BlobServiceClient(endpoint, credential);
    } catch (err) {
      throw new Error(`Azure client init (${endpoint}) failed: ${err instanceof Error ? err.message : String(err)}`);
    }
  }

  throw new Error(
    "Missing Azure Storage configuration. Set AZURE_STORAGE_CONNECTION_STRING (or AZURE_STORAGE_ACCOUNT_NAME and AZURE_STORAGE_ACCOUNT_KEY).",
  );
}

async function initStorage(): Promise<StorageContext> {
  const serviceClient = createBlobServiceClient();
  const mediaContainerName =
    cleanEnv("AZURE_STORAGE_MEDIA_CONTAINER") ||
    cleanEnv("AZURE_STORAGE_CONTAINER_NAME") ||
    DEFAULT_MEDIA_CONTAINER;
  const dataContainerName = cleanEnv("AZURE_STORAGE_DATA_CONTAINER") || DEFAULT_DATA_CONTAINER;

  const mediaContainer = serviceClient.getContainerClient(mediaContainerName);
  const dataContainer = serviceClient.getContainerClient(dataContainerName);

  try {
    await Promise.all([mediaContainer.createIfNotExists(), dataContainer.createIfNotExists()]);
  } catch (err) {
    throw new Error(`Azure container init (${mediaContainer.url}) failed: ${err instanceof Error ? err.message : String(err)}`);
  }

  return { mediaContainer, dataContainer };
}

export function getStorage(): Promise<StorageContext> {
  if (!storagePromise) {
    storagePromise = initStorage().catch((err) => {
      storagePromise = undefined;
      throw err;
    });
  }
  return storagePromise;
}

export async function createReadSasUrl(blobName: string, expiresInSeconds = 60 * 60 * 6): Promise<string> {
  const { mediaContainer } = await getStorage();
  const blobClient = mediaContainer.getBlockBlobClient(blobName);
  return blobClient.generateSasUrl({
    permissions: BlobSASPermissions.parse("r"),
    expiresOn: new Date(Date.now() + expiresInSeconds * 1000),
  });
}

export async function createUploadSasUrl(blobName: string, expiresInSeconds = 60 * 15): Promise<string> {
  const { mediaContainer } = await getStorage();
  const blobClient = mediaContainer.getBlockBlobClient(blobName);
  try {
    return await blobClient.generateSasUrl({
      permissions: BlobSASPermissions.parse("cw"),
      expiresOn: new Date(Date.now() + expiresInSeconds * 1000),
    });
  } catch (err) {
    throw new Error(`Azure SAS generation (${blobClient.url}) failed: ${err instanceof Error ? err.message : String(err)}`);
  }
}

export async function deleteMediaBlob(blobName: string): Promise<void> {
  const { mediaContainer } = await getStorage();
  await mediaContainer.getBlockBlobClient(blobName).deleteIfExists();
}

export async function listMediaBlobNames(): Promise<Set<string>> {
  const { mediaContainer } = await getStorage();
  const names = new Set<string>();
  for await (const blob of mediaContainer.listBlobsFlat()) {
    names.add(blob.name);
  }
  return names;
}

export async function listJsonBlobs<T>(prefix: string): Promise<T[]> {
  const { dataContainer } = await getStorage();
  const names: string[] = [];
  for await (const blob of dataContainer.listBlobsFlat({ prefix })) {
    names.push(blob.name);
  }
  const items = await Promise.all(
    names.map(async (name) => {
      const buf = await dataContainer.getBlockBlobClient(name).downloadToBuffer();
      return JSON.parse(buf.toString("utf-8")) as T;
    }),
  );
  return items;
}

export async function readJsonBlob<T>(blobName: string): Promise<T | null> {
  const { dataContainer } = await getStorage();
  const client = dataContainer.getBlockBlobClient(blobName);
  if (!(await client.exists())) return null;
  const buf = await client.downloadToBuffer();
  return JSON.parse(buf.toString("utf-8")) as T;
}

export async function putJsonBlob(blobName: string, payload: unknown): Promise<void> {
  const { dataContainer } = await getStorage();
  const body = JSON.stringify(payload);
  await dataContainer.getBlockBlobClient(blobName).upload(body, Buffer.byteLength(body), {
    blobHTTPHeaders: { blobContentType: "application/json" },
  });
}

export async function deleteJsonBlob(blobName: string): Promise<void> {
  const { dataContainer } = await getStorage();
  await dataContainer.getBlockBlobClient(blobName).deleteIfExists();
}
