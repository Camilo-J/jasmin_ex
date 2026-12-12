defmodule JasminEx.MtSubmitPipeline.ConcatReference.Lease do
  @moduledoc """
  Durable ownership record for an allocated multipart concatenation reference.
  """

  @enforce_keys [:domain, :reference, :owner_id, :expires_at_ms]
  defstruct [:domain, :reference, :owner_id, :expires_at_ms]

  @type t :: %__MODULE__{
          domain: String.t(),
          reference: 1..255,
          owner_id: String.t(),
          expires_at_ms: integer()
        }
end
