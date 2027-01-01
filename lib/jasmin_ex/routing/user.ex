defmodule JasminEx.Routing.User do
  @moduledoc false

  alias JasminEx.Routing.Credential
  alias JasminEx.Routing.Group

  @uid_pattern ~r/^[A-Za-z0-9_-]{1,16}$/
  @username_pattern ~r/^[A-Za-z0-9_-]{1,15}$/

  @enforce_keys [:uid, :gid, :username, :credential, :enabled]
  defstruct @enforce_keys ++
              [
                set_dlr_level: true,
                http_set_dlr_method: true
              ]

  @type t :: %__MODULE__{
          uid: String.t(),
          gid: String.t() | nil,
          username: String.t(),
          credential: Credential.t(),
          enabled: boolean(),
          set_dlr_level: boolean(),
          http_set_dlr_method: boolean()
        }

  @spec new(keyword()) ::
          {:ok, t()}
          | {:error,
             :unknown_group
             | :invalid_uid
             | :invalid_username
             | :invalid_secret
             | :invalid_enabled
             | :invalid_dlr_permission}
  def new(attrs) when is_list(attrs) do
    with {:ok, gid} <- optional_gid(attrs),
         {:ok, uid} <- validate_uid(Keyword.get(attrs, :uid)),
         {:ok, username} <- validate_username(Keyword.get(attrs, :username)),
         {:ok, enabled} <- validate_enabled(Keyword.get(attrs, :enabled, true)),
         {:ok, credential} <- Credential.hash(Keyword.get(attrs, :secret)),
         {:ok, set_dlr_level} <-
           validate_dlr_permission(Keyword.get(attrs, :set_dlr_level, true)),
         {:ok, http_set_dlr_method} <-
           validate_dlr_permission(Keyword.get(attrs, :http_set_dlr_method, true)) do
      {:ok,
       %__MODULE__{
         uid: uid,
         gid: gid,
         username: username,
         credential: credential,
         enabled: enabled,
         set_dlr_level: set_dlr_level,
         http_set_dlr_method: http_set_dlr_method
       }}
    end
  end

  def new(_attrs), do: {:error, :unknown_group}

  @spec set_dlr_level(t(), term()) :: {:ok, t()} | {:error, :invalid_dlr_permission}
  def set_dlr_level(%__MODULE__{} = user, value) when is_boolean(value) do
    {:ok, %{user | set_dlr_level: value}}
  end

  def set_dlr_level(%__MODULE__{}, _value), do: {:error, :invalid_dlr_permission}

  @spec set_http_set_dlr_method(t(), term()) :: {:ok, t()} | {:error, :invalid_dlr_permission}
  def set_http_set_dlr_method(%__MODULE__{} = user, value) when is_boolean(value) do
    {:ok, %{user | http_set_dlr_method: value}}
  end

  def set_http_set_dlr_method(%__MODULE__{}, _value), do: {:error, :invalid_dlr_permission}

  # Only an omitted group means "no group". An explicit nil is usually a failed
  # lookup, and a :gid key is a mistake for :group, so both fail closed.
  defp optional_gid(attrs) do
    case {Keyword.fetch(attrs, :group), Keyword.has_key?(attrs, :gid)} do
      {{:ok, %Group{gid: gid}}, false} -> {:ok, gid}
      {:error, false} -> {:ok, nil}
      _invalid -> {:error, :unknown_group}
    end
  end

  defp validate_uid(uid) when is_binary(uid) do
    if Regex.match?(@uid_pattern, uid), do: {:ok, uid}, else: {:error, :invalid_uid}
  end

  defp validate_uid(_uid), do: {:error, :invalid_uid}

  defp validate_username(username) when is_binary(username) do
    if Regex.match?(@username_pattern, username),
      do: {:ok, username},
      else: {:error, :invalid_username}
  end

  defp validate_username(_username), do: {:error, :invalid_username}

  defp validate_enabled(enabled) when is_boolean(enabled), do: {:ok, enabled}
  defp validate_enabled(_enabled), do: {:error, :invalid_enabled}

  defp validate_dlr_permission(value) when is_boolean(value), do: {:ok, value}
  defp validate_dlr_permission(_value), do: {:error, :invalid_dlr_permission}
end
