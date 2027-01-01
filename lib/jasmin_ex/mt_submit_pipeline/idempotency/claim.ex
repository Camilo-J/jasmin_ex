defmodule JasminEx.MtSubmitPipeline.Idempotency.Claim do
  @moduledoc """
  Ownership of one idempotency record by the current request.
  """

  @derive {Inspect, except: [:key_id, :owner]}
  @enforce_keys [:key_id, :owner, :message_id]
  defstruct [:key_id, :owner, :message_id, checkpoint: nil]

  @type t :: %__MODULE__{
          key_id: JasminEx.MtSubmitPipeline.Idempotency.key_id(),
          owner: String.t(),
          message_id: String.t(),
          checkpoint: JasminEx.MtSubmitPipeline.Idempotency.checkpoint() | nil
        }
end
