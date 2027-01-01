using System.Threading.Tasks.Dataflow;
using SampleTPLDataflow.Core.Facebook;
using SampleTPLDataflow.Core.Line;
using SampleTPLDataflow.Core.Telegram;
using SampleTPLDataflow.SharedKernel;
using Microsoft.Extensions.Logging;

namespace SampleTPLDataflow.Application;

internal class BatchBlockDataflowHandler(
	ILogger<BatchBlockDataflowHandler> logger,
	IPhoneUtensil phoneUtensil,
	IFacebookService facebookService,
	ILineService lineService,
	ITelegramService telegramService) : BatchDataflowHandlerBase(logger, phoneUtensil, facebookService, lineService, telegramService)
{
	private BatchBlock<DataflowMessage>? _batchBlock;

	protected override bool IsPrepared => _batchBlock is not null;

	protected override void Prepare()
	{
		// 累積 10 條訊息，就進行批次處理
		_batchBlock = new BatchBlock<DataflowMessage>(10);
		_batchBlock.LinkTo(CreateDeliveryBlock(), LinkOptions);
	}

	protected override void Post(DataflowMessage message) => _batchBlock?.Post(message);

	protected override void Complete() => _batchBlock?.Complete();
}
