using System.Reactive.Linq;
using System.Reactive.Subjects;
using System.Threading.Tasks.Dataflow;
using SampleTPLDataflow.Core.Facebook;
using SampleTPLDataflow.Core.Line;
using SampleTPLDataflow.Core.Telegram;
using SampleTPLDataflow.SharedKernel;
using Microsoft.Extensions.Logging;

namespace SampleTPLDataflow.Application;

internal class BatchRXBlockDataflowHandler(
	ILogger<BatchRXBlockDataflowHandler> logger,
	IPhoneUtensil phoneUtensil,
	IFacebookService facebookService,
	ILineService lineService,
	ITelegramService telegramService) : BatchDataflowHandlerBase(logger, phoneUtensil, facebookService, lineService, telegramService)
{
	private Subject<DataflowMessage?>? _messageSubject;

	protected override bool IsPrepared => _messageSubject is not null;

	protected override void Prepare()
	{
		var deliveryBlock = CreateDeliveryBlock();

		_messageSubject = new Subject<DataflowMessage?>();
		_messageSubject
		   .Buffer(TimeSpan.FromSeconds(30), 10)  // 每 30 秒或累積 10 條訊息，就進行批次處理
		   .Where(batch => batch.Count > 0)  // 只處理有訊息的批次
		   .Do(batch => deliveryBlock.Post(item: [.. batch!]))
		   .Subscribe();
	}

	protected override void Post(DataflowMessage message) => _messageSubject?.OnNext(message);

	protected override void Complete() => _messageSubject?.OnCompleted();
}
