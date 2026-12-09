using ConsumerDLQService.Services;

var builder = Host.CreateApplicationBuilder(args);
builder.Services.AddHostedService<KafkaDLQService>();

var host = builder.Build();
host.Run();
