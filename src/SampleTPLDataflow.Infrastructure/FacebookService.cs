using SampleTPLDataflow.Core.Facebook;
using SampleTPLDataflow.SharedKernel;
using Microsoft.Extensions.Logging;

namespace SampleTPLDataflow.Infrastructure;

internal class FacebookService(
	ILogger<FacebookService> logger,
	TimeProvider timeProvider) : IFacebookService
{
	public Task SendMessageAsync(DataflowMessage message, CancellationToken cancellationToken = default)
	{
		logger.LogInformation("{logInformation}", new
		{
			LogAt = timeProvider.GetUtcNow(),
			Message = message
		});

		return Task.CompletedTask;
	}
}
