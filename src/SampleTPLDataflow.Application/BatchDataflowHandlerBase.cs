using System.Threading.Tasks.Dataflow;
using SampleTPLDataflow.Core.Facebook;
using SampleTPLDataflow.Core.Line;
using SampleTPLDataflow.Core.Telegram;
using SampleTPLDataflow.SharedKernel;
using Microsoft.Extensions.Logging;

namespace SampleTPLDataflow.Application;

/// <summary>
/// Delivery of a batch to every channel. The handlers that derive from it only differ in how they collect a batch.
/// </summary>
internal abstract class BatchDataflowHandlerBase(
	ILogger logger,
	IPhoneUtensil phoneUtensil,
	IFacebookService facebookService,
	ILineService lineService,
	ITelegramService telegramService) : DataflowHandlerBase
{
	/// <summary>
	/// Creates the block that hides the phone numbers of a batch, linked to the blocks that send it to every channel.
	/// </summary>
	protected ITargetBlock<DataflowMessage[]> CreateDeliveryBlock()
	{
		// 管線由所有請求共用，不可沿用第一個請求的 CancellationToken
		async Task SendMessageAsync(ICommunicationService service, DataflowMessage[] messages)
		{
			try
			{
				foreach (var message in messages)
				{
					await service.SendMessageAsync(message, CancellationToken.None).ConfigureAwait(false);
				}
			}
			catch (Exception ex)
			{
				logger.LogError(ex, "發送訊息時發生錯誤");
			}
		}

		// 建立ActionBlock
		ActionBlock<DataflowMessage[]> CreateActionBlock(Func<DataflowMessage[], Task> action)
		{
			return new ActionBlock<DataflowMessage[]>(action);
		}

		var facebookActionBlock = CreateActionBlock((DataflowMessage[] msg) => SendMessageAsync(facebookService, msg));
		var lineActionBlock = CreateActionBlock((DataflowMessage[] msg) => SendMessageAsync(lineService, msg));
		var telegramActionBlock = CreateActionBlock((DataflowMessage[] msg) => SendMessageAsync(telegramService, msg));

		// BroadcastBlock來直接連接
		var broadcastMessageBlock = new BroadcastBlock<DataflowMessage[]>(msg => msg);
		broadcastMessageBlock.LinkTo(facebookActionBlock, LinkOptions);
		broadcastMessageBlock.LinkTo(lineActionBlock, LinkOptions);
		broadcastMessageBlock.LinkTo(telegramActionBlock, LinkOptions);

		// 號碼隱藏處理
		var hidePhoneNumberBlock = new TransformBlock<DataflowMessage[], DataflowMessage[]>(msgs =>
		{
			ArgumentNullException.ThrowIfNull(msgs);

			var transform = new List<DataflowMessage>();
			foreach (var msg in msgs)
			{
				var phone = phoneUtensil.HidePhoneNumber(msg.Phone);
				transform.Add(new DataflowMessage(Phone: phone, Message: msg.Message));
			}

			return [.. transform];
		});

		hidePhoneNumberBlock.LinkTo(broadcastMessageBlock, LinkOptions);

		return hidePhoneNumberBlock;
	}
}
