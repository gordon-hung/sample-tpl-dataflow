using System.Threading.Tasks.Dataflow;
using SampleTPLDataflow.SharedKernel;

namespace SampleTPLDataflow.Application;

/// <summary>
/// Lifetime of a pipeline that every request shares: the first message builds it once, disposing completes it.
/// </summary>
internal abstract class DataflowHandlerBase : IDataflowHandler, IDisposable, IAsyncDisposable
{
	private readonly SemaphoreSlim _semaphoreSlim = new(1, 1);
	private readonly CancellationTokenSource _cancellationTokenSource = new();
	private bool _disposedValue;

	/// <summary>
	/// Gets the options that pass completion on to the next block.
	/// </summary>
	protected static DataflowLinkOptions LinkOptions { get; } = new() { PropagateCompletion = true };

	/// <summary>
	/// Gets a value indicating whether the pipeline has been built.
	/// </summary>
	protected abstract bool IsPrepared { get; }

	public async Task HandlerAsync(DataflowMessage message, CancellationToken cancellationToken = default)
	{
		if (!IsPrepared)
		{
			await PrepareAsync(cancellationToken).ConfigureAwait(false);
		}

		Post(message);
	}

	public ValueTask DisposeAsync()
	{
		Dispose(true);
		GC.SuppressFinalize(this);

		return ValueTask.CompletedTask;
	}

	public void Dispose()
	{
		// 請勿變更此程式碼。請將清除程式碼放入 'Dispose(bool disposing)' 方法
		Dispose(disposing: true);
		GC.SuppressFinalize(this);
	}

	/// <summary>
	/// Builds the blocks and links them.
	/// </summary>
	protected abstract void Prepare();

	/// <summary>
	/// Hands a message to the first block.
	/// </summary>
	protected abstract void Post(DataflowMessage message);

	/// <summary>
	/// Completes the first block, so the messages it still holds are delivered.
	/// </summary>
	protected abstract void Complete();

	protected virtual void Dispose(bool disposing)
	{
		if (!_disposedValue)
		{
			if (disposing)
			{
				Complete();
				_cancellationTokenSource.Cancel();
			}

			_cancellationTokenSource.Dispose();
			_disposedValue = true;
		}
	}

	private async Task PrepareAsync(CancellationToken cancellationToken = default)
	{
		using var cts = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken, _cancellationTokenSource.Token);

		await _semaphoreSlim.WaitAsync(cts.Token).ConfigureAwait(false);

		try
		{
			if (!IsPrepared)
			{
				Prepare();
			}
		}
		finally
		{
			_semaphoreSlim.Release();
		}
	}
}
