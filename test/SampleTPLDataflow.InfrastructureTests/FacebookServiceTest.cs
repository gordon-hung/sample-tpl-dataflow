using SampleTPLDataflow.Infrastructure;
using SampleTPLDataflow.SharedKernel;
using Microsoft.Extensions.Logging;
using NSubstitute;

namespace SampleTPLDataflow.InfrastructureTests;
public class FacebookServiceTest
{
	[Fact]
	public async Task SendMessageAsync()
	{
		var fakeLogger = Substitute.For<ILogger>();
		var fakeLoggerFactory = Substitute.For<ILoggerFactory>();
		_ = fakeLoggerFactory.CreateLogger(Arg.Any<string>()).Returns(fakeLogger);
		var fakeTimeProvider = Substitute.For<TimeProvider>();

		var sut = new FacebookService(new Logger<FacebookService>(fakeLoggerFactory), fakeTimeProvider);

		var cancellationTokenSource = new CancellationTokenSource();

		var message = new DataflowMessage(
			Phone: "0912345678",
			Message: "Hello, World!");

		await sut.SendMessageAsync(
			message: message,
			cancellationToken: cancellationTokenSource.Token);

		var call = Assert.Single(fakeLogger.ReceivedCalls(), x => x.GetMethodInfo().Name == nameof(ILogger.Log));
		Assert.Contains(message.ToString(), call.GetArguments()[2]!.ToString());
	}
}
