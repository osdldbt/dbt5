/*
 * This file is released under the terms of the Artistic License.  Please see
 * the file LICENSE, included in this package, for details.
 *
 * Copyright The DBT-5 Authors
 */

#ifndef DBT5_CONSTS_H
#define DBT5_CONSTS_H

#include <string>
using namespace std;

namespace TPCE
{
const int iMaxPort = 8;
const int iDefaultMaxRetries = 1000;
// The status of a transaction the Brokerage House gave up on.  A transaction
// that never completes is an error (TPC-E clause 6.1.1.2) and an error has a
// negative status (clause 3.2.1.8).  EGen's own errors are -111 and lower.
const int iStatusGaveUp = -1;
const int iMaxConnectString = 256;

const int iBrokerageHousePort = 30000;
const int iMarketExchangePort = 30010;

// Transaction Names
static const char szTransactionName[12][18] = { "SECURITY_DETAIL",
	"BROKER_VOLUME", "CUSTOMER_POSITION", "MARKET_WATCH", "TRADE_STATUS",
	"TRADE_LOOKUP", "TRADE_ORDER", "TRADE_UPDATE", "MARKET_FEED",
	"TRADE_RESULT", "DATA_MAINTENANCE", "TRADE_CLEANUP" };

// PostgreSQL Messages
static const std::string PGSQL_SERIALIZE_ERROR
		= "ERROR:  could not serialize access due to concurrent update";
static const std::string PGSQL_RECOVERY_ERROR
		= "FATAL:  the database system is in recovery mode";
static const std::string PGSQL_CONNECTION_FAILED
		= "Connection to database failed";
}

#endif // DBT5_CONSTS_H
