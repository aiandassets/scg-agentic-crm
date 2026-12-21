import type {
  CreateParams,
  CreateResult,
  DataProvider,
  DeleteManyParams,
  DeleteManyResult,
  DeleteParams,
  DeleteResult,
  GetListParams,
  GetListResult,
  GetManyParams,
  GetManyReferenceParams,
  GetManyReferenceResult,
  GetManyResult,
  GetOneParams,
  GetOneResult,
  Identifier,
  RaRecord,
  UpdateManyParams,
  UpdateManyResult,
  UpdateParams,
  UpdateResult,
} from "ra-core";

const API_BASE = "/v1/ra";

async function fetchJson<T>(
  url: string,
  init?: RequestInit,
): Promise<{ json: T; headers: Headers }> {
  const res = await fetch(url, {
    ...init,
    headers: {
      "Content-Type": "application/json",
      ...(init?.headers ?? {}),
    },
  });
  if (!res.ok) {
    const text = await res.text().catch(() => res.statusText);
    throw new Error(`API ${res.status}: ${text.slice(0, 240)}`);
  }
  const json = (await res.json()) as T;
  return { json, headers: res.headers };
}

function buildQuery(params: GetListParams): string {
  const qs = new URLSearchParams();
  const page = params.pagination?.page ?? 1;
  const perPage = params.pagination?.perPage ?? 25;
  const start = Math.max(0, (page - 1) * perPage);
  const end = start + perPage;
  qs.set("_start", String(start));
  qs.set("_end", String(end));
  if (params.sort?.field) {
    qs.set("_sort", params.sort.field);
    qs.set("_order", params.sort.order ?? "DESC");
  }
  for (const [k, v] of Object.entries(params.filter ?? {})) {
    if (v !== undefined && v !== null && v !== "") {
      qs.set(k, String(v));
    }
  }
  return qs.toString();
}

export const localPgDataProvider: DataProvider = {
  getList: async <RecordType extends RaRecord = RaRecord>(
    resource: string,
    params: GetListParams,
  ): Promise<GetListResult<RecordType>> => {
    const { json, headers } = await fetchJson<RecordType[]>(
      `${API_BASE}/${resource}?${buildQuery(params)}`,
    );
    const totalHeader = headers.get("X-Total-Count");
    const total = totalHeader ? parseInt(totalHeader, 10) : json.length;
    return { data: json, total: Number.isFinite(total) ? total : json.length };
  },

  getOne: async <RecordType extends RaRecord = RaRecord>(
    resource: string,
    params: GetOneParams<RecordType>,
  ): Promise<GetOneResult<RecordType>> => {
    const { json } = await fetchJson<RecordType>(
      `${API_BASE}/${resource}/${encodeURIComponent(String(params.id))}`,
    );
    return { data: json };
  },

  getMany: async <RecordType extends RaRecord = RaRecord>(
    resource: string,
    params: GetManyParams<RecordType>,
  ): Promise<GetManyResult<RecordType>> => {
    const data = await Promise.all(
      params.ids.map(async (id: Identifier) => {
        const { json } = await fetchJson<RecordType>(
          `${API_BASE}/${resource}/${encodeURIComponent(String(id))}`,
        );
        return json;
      }),
    );
    return { data };
  },

  getManyReference: async <RecordType extends RaRecord = RaRecord>(
    resource: string,
    params: GetManyReferenceParams,
  ): Promise<GetManyReferenceResult<RecordType>> => {
    const mergedFilter = {
      ...(params.filter ?? {}),
      [params.target]: params.id,
    };
    return localPgDataProvider.getList<RecordType>(resource, {
      ...params,
      filter: mergedFilter,
    });
  },

  create: async <RecordType extends RaRecord = RaRecord>(
    resource: string,
    params: CreateParams<RecordType>,
  ): Promise<CreateResult<RecordType>> => {
    const { json } = await fetchJson<RecordType>(`${API_BASE}/${resource}`, {
      method: "POST",
      body: JSON.stringify(params.data),
    });
    return { data: json };
  },

  update: async <RecordType extends RaRecord = RaRecord>(
    resource: string,
    params: UpdateParams<RecordType>,
  ): Promise<UpdateResult<RecordType>> => {
    const { json } = await fetchJson<RecordType>(
      `${API_BASE}/${resource}/${encodeURIComponent(String(params.id))}`,
      {
        method: "PUT",
        body: JSON.stringify(params.data),
      },
    );
    return { data: json };
  },

  updateMany: async <RecordType extends RaRecord = RaRecord>(
    resource: string,
    params: UpdateManyParams<RecordType>,
  ): Promise<UpdateManyResult<RecordType>> => {
    await Promise.all(
      params.ids.map((id) =>
        fetchJson(`${API_BASE}/${resource}/${encodeURIComponent(String(id))}`, {
          method: "PUT",
          body: JSON.stringify(params.data),
        }),
      ),
    );
    return { data: params.ids };
  },

  delete: async <RecordType extends RaRecord = RaRecord>(
    resource: string,
    params: DeleteParams<RecordType>,
  ): Promise<DeleteResult<RecordType>> => {
    const { json } = await fetchJson<RecordType>(
      `${API_BASE}/${resource}/${encodeURIComponent(String(params.id))}`,
      { method: "DELETE" },
    );
    return { data: json };
  },

  deleteMany: async <RecordType extends RaRecord = RaRecord>(
    resource: string,
    params: DeleteManyParams<RecordType>,
  ): Promise<DeleteManyResult<RecordType>> => {
    await Promise.all(
      params.ids.map((id) =>
        fetchJson(`${API_BASE}/${resource}/${encodeURIComponent(String(id))}`, {
          method: "DELETE",
        }),
      ),
    );
    return { data: params.ids };
  },
};
