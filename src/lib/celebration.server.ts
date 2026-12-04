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

function createBlobServiceClient(): BlobServiceClient {
  const connectionString = cleanEnv("AZURE_STORAGE_CONNECTION_STRING");
  if (connectionString) {
    try {
      return BlobServiceClient.fromConnectionString(connectionString);
    } catch (err) {
      throw new Error(`Azure client init failed: ${err instanceof Error ? err.message : String(err)}`);
    }
  }

  const accountName = cleanEnv("AZURE_STORAGE_ACCOUNT_NAME");
  const accountKey = cleanEnv("AZURE_STORAGE_ACCOUNT_KEY");
  if (accountName && accountKey) {
    try {
      const credential = new StorageSharedKeyCredential(accountName, accountKey);
      return new BlobServiceClient(`https://${accountName}.blob.core.windows.net`, credential);
    } catch (err) {
      throw new Error(`Azure client init (${accountName}) failed: ${err instanceof Error ? err.message : String(err)}`);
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
