defmodule Kayrock.Compression.Zstd do
  @moduledoc false
  @behaviour Kayrock.Compression.Codec

  alias Kayrock.Compression.Util

  @attr 4
  @default_level 3
  @min_level 1
  @max_level 22

  @compile {:no_warn_undefined, [:zstd, :ezstd]}
  @dialyzer {:nowarn_function, [do_compress: 2, decompress: 1]}

  @impl true
  def attr, do: @attr

  @impl true
  @spec compress(binary) :: binary
  def compress(data), do: compress(data, @default_level)

  @impl true
  @spec compress(binary, pos_integer | nil) :: binary
  def compress(data, nil), do: compress(data)

  def compress(data, level) do
    do_compress(data, Util.clamp(level, @min_level, @max_level))
  end

  # Mix recompiles dependencies when the OTP version changes.
  if Code.ensure_loaded?(:zstd) do
    @impl true
    @spec available?() :: boolean
    def available?, do: true

    @impl true
    @spec decompress(binary) :: binary
    def decompress(data) do
      data |> :zstd.decompress() |> IO.iodata_to_binary()
    end

    defp do_compress(data, level) do
      data |> :zstd.compress(%{compressionLevel: level}) |> IO.iodata_to_binary()
    end
  else
    @impl true
    @spec available?() :: boolean
    def available?, do: Code.ensure_loaded?(:ezstd)

    @impl true
    @spec decompress(binary) :: binary
    def decompress(data) do
      :ezstd.decompress(data)
    rescue
      UndefinedFunctionError ->
        reraise "Zstd compression unavailable. Requires OTP 28+ or {:ezstd, \"~> 1.0\"}",
                __STACKTRACE__
    end

    defp do_compress(data, level) do
      :ezstd.compress(data, level)
    rescue
      UndefinedFunctionError ->
        reraise "Zstd compression unavailable. Requires OTP 28+ or {:ezstd, \"~> 1.0\"}",
                __STACKTRACE__
    end
  end
end
