using System.Threading.Tasks.Dataflow;
using SampleTPLDataflow.Core.Facebook;
using SampleTPLDataflow.Core.Line;
using SampleTPLDataflow.Core.Telegram;
using SampleTPLDataflow.SharedKernel;
using Microsoft.Extensions.Logging;

namespace SampleTPLDataflow.Application;

internal class BroadcastBlockDataflowHandler(
	ILogger<BroadcastBlockDataflowHandler> logger,
	IPhoneUtensil phoneUtensil,
	IFacebookService facebookService,
	ILineService lineService,
	ITelegramService telegramService) : DataflowHandlerBase
{
	private BroadcastBlock<DataflowMessage>? _broadcastBlock;

	protected override bool IsPrepared => _broadcastBlock is not null;

	protected override void Prepare()
	{
		// 管線由所有請求共用，不可沿用第一個請求的 CancellationToken
		async Task SendMessageAsync(ICommunicationService service, DataflowMessage message)
		{
			try
			{
				await service.SendMessageAsync(message, CancellationToken.None).ConfigureAwait(false);
			}
			catch (Exception ex)
			{
				logger.LogError(ex, "發送訊息時發生錯誤");
			}
		}

		// 建立ActionBlock
		ActionBlock<DataflowMessage> CreateActionBlock(Func<DataflowMessage, Task> action)
		{
			return new ActionBlock<DataflowMessage>(action);
		}

		var facebookActionBlock = CreateActionBlock((DataflowMessage msg) => SendMessageAsync(facebookService, msg));
		var lineActionBlock = CreateActionBlock((DataflowMessage msg) => SendMessageAsync(lineService, msg));
		var telegramActionBlock = CreateActionBlock((DataflowMessage msg) => SendMessageAsync(telegramService, msg));

		// BroadcastBlock來直接連接
		var broadcastMessageBlock = new BroadcastBlock<DataflowMessage>(msg => msg);
		broadcastMessageBlock.LinkTo(facebookActionBlock, LinkOptions);
		broadcastMessageBlock.LinkTo(lineActionBlock, LinkOptions);
		broadcastMessageBlock.LinkTo(telegramActionBlock, LinkOptions);

		// 號碼隱藏處理
		var hidePhoneNumberBlock = new TransformBlock<DataflowMessage, DataflowMessage>(msg =>
		{
			ArgumentNullException.ThrowIfNull(msg);
			var phone = phoneUtensil.HidePhoneNumber(msg.Phone);
			return new DataflowMessage(Phone: phone, Message: msg.Message);
		});

		_broadcastBlock = new(message => message);
		_broadcastBlock.LinkTo(hidePhoneNumberBlock, LinkOptions);
		hidePhoneNumberBlock.LinkTo(broadcastMessageBlock, LinkOptions);
	}

	protected override void Post(DataflowMessage message) => _broadcastBlock?.Post(message);

	protected override void Complete() => _broadcastBlock?.Complete();
}
