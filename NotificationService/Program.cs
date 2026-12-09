using ConsumerNotificationService.Services;

var builder = Host.CreateApplicationBuilder(args);
builder.Services.AddHostedService<KafkaNotificationService>();

var host = builder.Build();
host.Run();
