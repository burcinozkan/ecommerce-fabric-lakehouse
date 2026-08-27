CREATE TABLE [dbo].[DimCustomer] (

	[customer_key] bigint NULL, 
	[customer_id] bigint NULL, 
	[full_name] varchar(200) NULL, 
	[email] varchar(255) NULL, 
	[city] varchar(100) NULL, 
	[segment] varchar(50) NULL
);