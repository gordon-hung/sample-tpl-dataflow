using System.Threading.Tasks.Dataflow;
using SampleTPLDataflow.Core.Facebook;
using SampleTPLDataflow.Core.Line;
using SampleTPLDataflow.Core.Telegram;
using SampleTPLDataflow.SharedKernel;
using Microsoft.Extensions.Logging;

namespace SampleTPLDataflow.Application;

internal class BatchTimerBlockDataflowHandler(
	ILogger<BatchTimerBlockDataflowHandler> logger,
	IPhoneUtensil phoneUtensil,
	IFacebookService facebookService,
	ILineService lineService,
	ITelegramService telegramService) : BatchDataflowHandlerBase(logger, phoneUtensil, facebookService, lineService, telegramService)
{
	private BatchBlock<DataflowMessage>? _batchBlock;
	private Timer? _timer;

	protected override bool IsPrepared => _batchBlock is not null;

	protected override void Prepare()
	{
		_batchBlock = new BatchBlock<DataflowMessage>(10);
		_batchBlock.LinkTo(CreateDeliveryBlock(), LinkOptions);

		// 每 30 秒或累積 10 條訊息，就進行批次處理
		_timer = new Timer(_ => _batchBlock?.TriggerBatch(), null, 0, 30000);
	}

	protected override void Post(DataflowMessage message) => _batchBlock?.Post(message);

	protected override void Complete()
	{
		_timer?.Dispose();
		_timer = null;
		_batchBlock?.Complete();
	}
}
