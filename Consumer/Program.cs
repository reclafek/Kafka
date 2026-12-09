using ConsumerPaymentService.Services;

var builder = Host.CreateApplicationBuilder(args);

builder.Services.AddHostedService<KafkaConsumerService>(); //AddHostedService nie tylko rejestruje obiekt, ale również zgłasza go Hostowi jako usługę, którą ma uruchamiać i zatrzymywać.
var host = builder.Build();
host.Run();
