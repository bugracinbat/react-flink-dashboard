import React from "react";
import { ArrowUpIcon, ArrowDownIcon } from "lucide-react";

const MetricCard = ({
  title,
  value,
  previousValue,
  unit = "",
  icon,
  className = "",
  isLoading = false,
}) => {
  const change = previousValue
    ? ((value - previousValue) / previousValue) * 100
    : 0;
  const isPositive = change >= 0;
  const formattedChange = Math.abs(change).toFixed(1);

  const formatValue = (val) => {
    if (typeof val !== "number") return val;

    if (val >= 1000000) {
      return (val / 1000000).toFixed(1) + "M";
    } else if (val >= 1000) {
      return (val / 1000).toFixed(1) + "K";
    }
    return val.toLocaleString();
  };

  return (
    <div
      className={`metric-card bg-white rounded-lg shadow-sm border border-gray-200 p-6 ${className}`}
    >
      <div className="flex items-center justify-between">
        <div className="flex-1">
          <p className="text-sm font-medium text-gray-600 mb-1">{title}</p>
          <div className="flex items-baseline space-x-2">
            {isLoading ? (
              <div className="h-8 w-20 bg-gray-200 rounded animate-pulse"></div>
            ) : (
              <>
                <p className="text-2xl font-bold text-gray-900">
                  {formatValue(value)}
                  {unit}
                </p>
                {previousValue !== undefined && (
                  <div
                    className={`flex items-center text-sm ${
                      isPositive ? "text-green-600" : "text-red-600"
                    }`}
                  >
                    {isPositive ? (
                      <ArrowUpIcon className="w-4 h-4 mr-1" />
                    ) : (
                      <ArrowDownIcon className="w-4 h-4 mr-1" />
                    )}
                    {formattedChange}%
                  </div>
                )}
              </>
            )}
          </div>
        </div>
        {icon && (
          <div className="flex-shrink-0">
            <div className="w-12 h-12 bg-blue-50 rounded-lg flex items-center justify-center">
              {React.cloneElement(icon, { className: "w-6 h-6 text-blue-600" })}
            </div>
          </div>
        )}
      </div>

      {/* Real-time indicator */}
      <div className="mt-4 flex items-center justify-between">
        <div className="flex items-center space-x-2">
          <div
            className={`w-2 h-2 rounded-full ${
              isLoading ? "bg-gray-400" : "bg-green-400 animate-pulse"
            }`}
          ></div>
          <span className="text-xs text-gray-500">
            {isLoading ? "Loading..." : "Live"}
          </span>
        </div>
        {change !== 0 && (
          <span className="text-xs text-gray-500">vs previous period</span>
        )}
      </div>
    </div>
  );
};

export default MetricCard;
