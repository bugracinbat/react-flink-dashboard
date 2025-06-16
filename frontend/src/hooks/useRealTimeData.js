import { useState, useEffect, useCallback, useRef } from "react";
import socketService from "../services/socket";

export const useRealTimeData = (eventType, maxDataPoints = 50) => {
  const [data, setData] = useState([]);
  const [isConnected, setIsConnected] = useState(false);
  const [lastUpdate, setLastUpdate] = useState(null);
  const unsubscribeRef = useRef(null);

  const addDataPoint = useCallback(
    (newData) => {
      setData((prevData) => {
        const updatedData = [
          ...prevData,
          { ...newData, timestamp: Date.now() },
        ];
        // Keep only the last maxDataPoints
        return updatedData.slice(-maxDataPoints);
      });
      setLastUpdate(new Date());
    },
    [] // Remove maxDataPoints dependency to prevent infinite re-renders
  );

  const clearData = useCallback(() => {
    setData([]);
  }, []);

  const isInitialized = useRef(false);

  useEffect(() => {
    // Prevent multiple initializations
    if (isInitialized.current) return;

    // Connect to socket service only once
    socketService.connect();
    isInitialized.current = true;

    // Update connection status
    const updateConnectionStatus = () => {
      setIsConnected(socketService.isConnected);
    };

    // Initial status check
    updateConnectionStatus();

    // Listen for connection changes less frequently
    const statusInterval = setInterval(updateConnectionStatus, 5000);

    return () => {
      clearInterval(statusInterval);
    };
  }, []); // Remove dependencies to prevent re-runs

  // Separate effect for event subscriptions
  useEffect(() => {
    if (!isInitialized.current || !eventType) return;

    // Clean up previous subscription
    if (unsubscribeRef.current) {
      unsubscribeRef.current();
    }

    // Subscribe to event type
    unsubscribeRef.current = socketService.on(eventType, addDataPoint);

    return () => {
      if (unsubscribeRef.current) {
        unsubscribeRef.current();
        unsubscribeRef.current = null;
      }
    };
  }, [eventType]); // Remove addDataPoint dependency

  return {
    data,
    isConnected,
    lastUpdate,
    addDataPoint,
    clearData,
    dataCount: data.length,
  };
};

export const useMultipleDataStreams = (eventTypes) => {
  const [streams, setStreams] = useState({});
  const [isConnected, setIsConnected] = useState(false);
  const isInitialized = useRef(false);
  const unsubscribeFunctionsRef = useRef([]);

  useEffect(() => {
    // Prevent multiple initializations
    if (isInitialized.current) return;

    socketService.connect();
    isInitialized.current = true;

    const updateConnectionStatus = () => {
      setIsConnected(socketService.isConnected);
    };

    updateConnectionStatus();
    const statusInterval = setInterval(updateConnectionStatus, 5000);

    return () => {
      clearInterval(statusInterval);
    };
  }, []);

  // Store eventTypes to detect changes
  const eventTypesRef = useRef([]);
  const prevEventTypesStr = useRef("");

  useEffect(() => {
    if (!isInitialized.current) return;

    // Check if eventTypes actually changed
    const currentEventTypesStr = JSON.stringify(eventTypes);
    if (currentEventTypesStr === prevEventTypesStr.current) return;

    prevEventTypesStr.current = currentEventTypesStr;
    eventTypesRef.current = eventTypes;

    // Clean up previous subscriptions
    unsubscribeFunctionsRef.current.forEach((unsubscribe) => unsubscribe());
    unsubscribeFunctionsRef.current = [];

    // Initialize streams
    const initialStreams = {};
    eventTypes.forEach((eventType) => {
      initialStreams[eventType] = [];
    });
    setStreams(initialStreams);

    // Set up listeners for each event type
    const unsubscribeFunctions = eventTypes.map((eventType) => {
      return socketService.on(eventType, (data) => {
        setStreams((prevStreams) => ({
          ...prevStreams,
          [eventType]: [
            ...prevStreams[eventType].slice(-49), // Keep last 49 + new one = 50
            { ...data, timestamp: Date.now() },
          ],
        }));
      });
    });

    unsubscribeFunctionsRef.current = unsubscribeFunctions;

    return () => {
      unsubscribeFunctions.forEach((unsubscribe) => unsubscribe());
    };
  }, [eventTypes]);

  const getStreamData = useCallback(
    (eventType) => {
      return streams[eventType] || [];
    },
    [streams]
  );

  const getLatestValue = useCallback(
    (eventType, field) => {
      const streamData = streams[eventType] || [];
      const latest = streamData[streamData.length - 1];
      return latest ? latest[field] : null;
    },
    [streams]
  );

  return {
    streams,
    isConnected,
    getStreamData,
    getLatestValue,
  };
};
