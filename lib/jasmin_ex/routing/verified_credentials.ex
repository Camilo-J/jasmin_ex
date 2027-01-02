defmodule JasminEx.Routing.VerifiedCredentials do
  @moduledoc """
  Remembers passwords that were already verified, so a client that sends the same
  one on every request pays for the slow hash once per `:ttl_ms`.

  Only an HMAC of the stored credential and the password is kept, under a random
  key that lives as long as the table. Changing a password changes the stored
  credential, so the old one stops matching at once. Wrong passwords are never
  remembered and cost a full verification. Requests that ask for the same user
  and password at the same time share one, through `:single_flight`.

  This answers only whether the password is right. The caller still checks that
  the user and its group are enabled. The table belongs to the process that calls
  `new/1`.
  """

  alias JasminEx.Routing.{Credential, SingleFlight}

  @default_ttl_ms :timer.minutes(5)

  @derive {Inspect, except: [:key]}
  @enforce_keys [:table, :key, :ttl_ms, :clock, :verify, :single_flight]
  defstruct @enforce_keys

  @type t :: %__MODULE__{
          table: :ets.table(),
          key: binary(),
          ttl_ms: pos_integer(),
          clock: (-> integer()),
          single_flight: GenServer.server() | nil,
          verify: (Credential.t(), term() -> boolean())
        }

  @spec new(keyword()) :: t()
  def new(opts \\ []) do
    %__MODULE__{
      table: :ets.new(__MODULE__, [:set, :public, read_concurrency: true]),
      key: :crypto.strong_rand_bytes(32),
      ttl_ms: Keyword.get(opts, :ttl_ms, @default_ttl_ms),
      clock: Keyword.get(opts, :clock, fn -> System.monotonic_time(:millisecond) end),
      verify: Keyword.get(opts, :verify, &Credential.verify/2),
      single_flight: Keyword.get(opts, :single_flight)
    }
  end

  @spec verify(t() | nil, Credential.t(), term()) :: boolean()
  def verify(%__MODULE__{} = cache, credential, secret) when is_binary(secret) do
    fingerprint = fingerprint(cache, credential, secret)

    remembered?(cache, fingerprint) or
      SingleFlight.run(cache.single_flight, fingerprint, fn ->
        remembered?(cache, fingerprint) or
          (cache.verify.(credential, secret) and remember(cache, fingerprint))
      end)
  end

  def verify(_cache, credential, secret), do: Credential.verify(credential, secret)

  defp fingerprint(%{key: key}, credential, secret),
    do: :crypto.mac(:hmac, :sha256, key, [credential.salt, credential.digest, secret])

  defp remembered?(cache, fingerprint) do
    case :ets.lookup(cache.table, fingerprint) do
      [{^fingerprint, expires_at}] -> cache.clock.() < expires_at
      [] -> false
    end
  end

  defp remember(cache, fingerprint) do
    now = cache.clock.()
    :ets.select_delete(cache.table, [{{:_, :"$1"}, [{:"=<", :"$1", now}], [true]}])
    :ets.insert(cache.table, {fingerprint, now + cache.ttl_ms})
  end
end
